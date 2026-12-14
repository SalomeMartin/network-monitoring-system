
import os
import shutil
import sqlite3
from datetime import datetime

import pandas as pd

from noc import config
from noc.pipeline import (
    _prepare_chunk,
    _merge_site_incidents,
    _detect_sleeping_suspects,
    _suspect_record,
)


def detect_cell_events_3(dedup):
    """Detect events only when at least 3 consecutive intervals are down."""
    events = []

    for cell_id, group in dedup.groupby("cell_id", sort=False):
        group = group.sort_values("ts").reset_index(drop=True)
        run = []

        def save_run():
            if len(run) >= 3:
                events.append({
                    "cell_id": str(cell_id),
                    "start": run[0].ts,
                    "end": run[-1].ts,
                })

        for row in group.itertuples():
            if bool(row.is_down):
                if run and (row.ts - run[-1].ts).total_seconds() > 300:
                    save_run()
                    run = []
                run.append(row)
            else:
                save_run()
                run = []

        save_run()

    return events


def main():
    db_path = config.DATABASE_PATH
    late_path = os.path.join(config.BASE_DIR, "data", "raw", "kpi_late.csv")

    if not os.path.exists(db_path):
        raise FileNotFoundError(f"Database not found: {db_path}")
    if not os.path.exists(late_path):
        raise FileNotFoundError(f"Late KPI file not found: {late_path}")

    # Make a timestamped backup before changing the database.
    backup_path = os.path.join(
        os.path.dirname(db_path),
        "noc_before_change_" + datetime.now().strftime("%Y%m%d_%H%M%S") + ".db"
    )
    shutil.copy2(db_path, backup_path)
    print("Database backup created:", backup_path)

    conn = sqlite3.connect(db_path)

    try:
        # Read existing clean records from the database, not the original feed.
        existing = pd.read_sql_query("SELECT * FROM kpi_clean", conn)
        existing["ts"] = pd.to_datetime(existing["ts"], errors="coerce")

        # Read and prepare only the 92 late rows.
        late_raw = pd.read_csv(late_path)
        late = _prepare_chunk(late_raw)

        if late.empty:
            raise ValueError("No valid rows were found in kpi_late.csv")

        affected_cells = set(late["cell_id"].astype(str))
        print("Late rows:", len(late))
        print("Affected cells:", len(affected_cells))

        # Separate unaffected cells from the affected cells.
        unaffected = existing[
            ~existing["cell_id"].astype(str).isin(affected_cells)
        ].copy()

        affected_existing = existing[
            existing["cell_id"].astype(str).isin(affected_cells)
        ].copy()

        source_columns = [
            "ingest_seq", "ts", "cell_id", "dl_bytes_total",
            "prb_util", "rrc_conn", "drop_calls",
            "call_attempts", "avail_sec"
        ]

        combined = pd.concat(
            [
                affected_existing[source_columns],
                late[source_columns],
            ],
            ignore_index=True
        )

        # R1: highest ingest_seq wins for each cell and timestamp.
        combined = combined.sort_values(
            "ingest_seq", ascending=False, kind="stable"
        )
        combined = combined.drop_duplicates(
            subset=["cell_id", "ts"], keep="first"
        )

        # Recalculate running-counter traffic for all affected-cell history.
        combined = combined.sort_values(
            ["cell_id", "ts", "ingest_seq"]
        ).reset_index(drop=True)

        previous = combined.groupby("cell_id")["dl_bytes_total"].shift(1)
        delta = combined["dl_bytes_total"] - previous

        combined["traffic_delta_bytes"] = delta.where(
            previous.notna() & (delta >= 0),
            combined["dl_bytes_total"]
        )
        combined.loc[previous.isna(), "traffic_delta_bytes"] = 0

        combined["traffic_gb"] = (
            combined["traffic_delta_bytes"].fillna(0) / 1_000_000_000
        )

        # R4: only explicit zero availability means down.
        combined["is_down"] = combined["avail_sec"].eq(0).fillna(False)

        # Combine the updated cells with untouched cells.
        clean = pd.concat([unaffected, combined], ignore_index=True)
        clean["ts"] = pd.to_datetime(clean["ts"], errors="coerce")
        clean = clean.sort_values(
            ["cell_id", "ts", "ingest_seq"]
        ).reset_index(drop=True)

        # Load the reference tables already stored in the database.
        cells = pd.read_sql_query("SELECT * FROM cells", conn)
        maintenance = pd.read_sql_query("SELECT * FROM maintenance", conn)

        maintenance["start_ist"] = pd.to_datetime(
            maintenance["start_ist"], errors="coerce"
        )
        maintenance["end_ist"] = pd.to_datetime(
            maintenance["end_ist"], errors="coerce"
        )

        # New incident rule: 3 consecutive down intervals.
        cell_events = detect_cell_events_3(clean)
        incidents = _merge_site_incidents(
            pd.DataFrame(cell_events), cells, maintenance
        ) if cell_events else []

        # Recalculate sleeping suspects using updated traffic deltas.
        suspects = _detect_sleeping_suspects(clean)

        # Replace derived database tables with the updated results.
        clean.to_sql("kpi_clean", conn, if_exists="replace", index=False)

        incident_columns = [
            "site_id", "start", "end", "duration_intervals",
            "cells", "classification", "maintenance_tickets"
        ]
        pd.DataFrame(
            incidents, columns=incident_columns
        ).to_sql("incidents", conn, if_exists="replace", index=False)

        suspect_columns = ["cell_id", "start", "end", "intervals", "evidence"]
        pd.DataFrame(
            suspects, columns=suspect_columns
        ).to_sql(
            "sleeping_suspects", conn, if_exists="replace", index=False
        )

        conn.commit()

        # Calculate the post-change assignment answers.
        total_traffic = float(clean["traffic_gb"].fillna(0).sum())
        unplanned = sum(
            1 for item in incidents
            if item["classification"] == "Unplanned"
        )
        planned = sum(
            1 for item in incidents
            if item["classification"] == "Planned"
        )

        print("\nCHANGE REQUEST RESULTS")
        print("======================")
        print("Clean KPI rows:", len(clean))
        print("Affected cells:", len(affected_cells))
        print("Total traffic after change (A6):", round(total_traffic, 2), "GB")
        print("Unplanned incidents after change (A7):", unplanned)
        print("Planned incidents:", planned)
        print("Total incidents:", len(incidents))
        print("Sleeping suspect periods:", len(suspects))
        print("\nBackup preserved at:", backup_path)

    finally:
        conn.close()


if __name__ == "__main__":
    main()
