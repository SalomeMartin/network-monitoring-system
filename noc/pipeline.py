
import os
import sqlite3
from concurrent.futures import ThreadPoolExecutor

import pandas as pd

from . import config


KPI_COLUMNS = [
    "ingest_seq", "ts", "cell_id", "dl_bytes_total", "prb_util",
    "rrc_conn", "drop_calls", "call_attempts", "avail_sec"
]

CELL_COLUMNS = [
    "cell_id", "site_id", "cluster", "vendor", "band_mhz"
]

MAINT_COLUMNS = [
    "ticket", "site_id", "activity", "start_ist", "end_ist"
]


def _prepare_chunk(frame):
    frame = frame.copy()

    frame["ingest_seq"] = pd.to_numeric(
        frame["ingest_seq"], errors="coerce"
    )

    # KPI timestamps are UTC (Z in the original CSV).
    frame["ts"] = pd.to_datetime(
        frame["ts"], errors="coerce", utc=True
    ).dt.tz_localize(None)

    frame["cell_id"] = (
        frame["cell_id"].astype(str).str.strip()
    )

    for col in [
        "dl_bytes_total", "prb_util", "rrc_conn",
        "drop_calls", "call_attempts", "avail_sec"
    ]:
        frame[col] = pd.to_numeric(
            frame[col], errors="coerce"
        )

    frame = frame.dropna(
        subset=["ingest_seq", "ts", "cell_id"]
    )

    frame = frame[frame["cell_id"] != ""]

    # R7: retain valid PRB values from 0 to 100.
    frame.loc[
        ~frame["prb_util"].between(0, 100),
        "prb_util"
    ] = pd.NA

    return frame


def _connect():
    os.makedirs(
        os.path.dirname(config.DATABASE_PATH) or ".",
        exist_ok=True
    )
    return sqlite3.connect(config.DATABASE_PATH)


def _read_reference_files():

    cells = pd.read_csv(
        config.CELLS_FILE,
        dtype={"cell_id": str, "site_id": str}
    )

    maintenance = pd.read_csv(
        config.MAINTENANCE_FILE,
        dtype={"site_id": str}
    )

    missing_cells = set(CELL_COLUMNS) - set(cells.columns)
    missing_maint = set(MAINT_COLUMNS) - set(maintenance.columns)

    if missing_cells:
        raise ValueError(
            f"cells.csv is missing columns: {sorted(missing_cells)}"
        )

    if missing_maint:
        raise ValueError(
            f"maintenance.csv is missing columns: {sorted(missing_maint)}"
        )

    cells = cells[CELL_COLUMNS].copy()
    maintenance = maintenance[MAINT_COLUMNS].copy()

    # Maintenance timestamps are IST.
    # Convert IST to UTC to match KPI timestamps.
    maintenance["start_ist"] = (
        pd.to_datetime(
            maintenance["start_ist"], errors="coerce"
        )
        .dt.tz_localize("Asia/Kolkata")
        .dt.tz_convert("UTC")
        .dt.tz_localize(None)
    )

    maintenance["end_ist"] = (
        pd.to_datetime(
            maintenance["end_ist"], errors="coerce"
        )
        .dt.tz_localize("Asia/Kolkata")
        .dt.tz_convert("UTC")
        .dt.tz_localize(None)
    )

    maintenance = maintenance.dropna(
        subset=["start_ist", "end_ist", "site_id"]
    )

    return cells, maintenance


def _merge_site_incidents(cell_events, cells, maintenance):

    if cell_events.empty:
        return []

    joined = cell_events.merge(
        cells[["cell_id", "site_id"]],
        on="cell_id",
        how="left"
    )

    joined = joined.dropna(subset=["site_id"])

    incidents = []

    for site_id, group in joined.groupby("site_id"):

        intervals = []

        for row in group.itertuples():
            intervals.append(
                (row.start, row.end, {str(row.cell_id)})
            )

        intervals.sort(key=lambda x: x[0])

        merged = []

        # R5: merge overlapping incidents at the same site.
        for start, end, cellset in intervals:

            if merged and start <= merged[-1][1]:

                old_start, old_end, old_cells = merged[-1]

                merged[-1] = (
                    old_start,
                    max(old_end, end),
                    old_cells | cellset
                )

            else:
                merged.append(
                    (start, end, set(cellset))
                )

        for start, end, cellset in merged:

            planned = False
            ticket_list = []

            site_windows = maintenance[
                maintenance["site_id"].astype(str)
                == str(site_id)
            ]

            for m in site_windows.itertuples():

                # R6: entire incident must be inside
                # the maintenance window.
                if (
                    start >= m.start_ist
                    and end <= m.end_ist
                ):
                    planned = True
                    ticket_list.append(str(m.ticket))

            incidents.append({
                "site_id": str(site_id),
                "start": start,
                "end": end,

                "duration_intervals": int(
                    round(
                        (end - start).total_seconds() / 300
                    )
                ) + 1,

                "cells": ", ".join(
                    sorted(cellset)
                ),

                "classification": (
                    "Planned" if planned else "Unplanned"
                ),

                "maintenance_tickets": ", ".join(
                    sorted(set(ticket_list))
                )
            })

    return sorted(
        incidents,
        key=lambda x: x["start"],
        reverse=True
    )


def _detect_cell_events(dedup):

    cell_events = []

    for cell_id, group in dedup.groupby(
        "cell_id", sort=False
    ):

        group = group.sort_values(
            "ts"
        ).reset_index(drop=True)

        run = []

        for row in group.itertuples():

            if bool(row.is_down):

                if run and (
                    row.ts - run[-1].ts
                ).total_seconds() > 300:

                    if len(run) >= 2:
                        cell_events.append({
                            "cell_id": str(cell_id),
                            "start": run[0].ts,
                            "end": run[-1].ts
                        })

                    run = []

                run.append(row)

            else:

                if len(run) >= 2:
                    cell_events.append({
                        "cell_id": str(cell_id),
                        "start": run[0].ts,
                        "end": run[-1].ts
                    })

                run = []

        if len(run) >= 2:
            cell_events.append({
                "cell_id": str(cell_id),
                "start": run[0].ts,
                "end": run[-1].ts
            })

    return cell_events


def _detect_sleeping_suspects(dedup):

    suspects = []

    min_run = config.SLEEPING_MIN_CONSECUTIVE_INTERVALS

    for cell_id, group in dedup.groupby(
        "cell_id", sort=False
    ):

        group = group.sort_values(
            "ts"
        ).reset_index(drop=True)

        quiet = (
            group["avail_sec"].gt(0)
            & group["rrc_conn"].eq(0)
            & group["traffic_delta_bytes"].eq(0)
        )

        run = []

        for idx, is_quiet in enumerate(quiet.tolist()):

            if run and (
                group.iloc[idx]["ts"]
                - group.iloc[run[-1]]["ts"]
            ).total_seconds() > 300:

                if len(run) >= min_run:
                    suspects.append(
                        _suspect_record(
                            str(cell_id),
                            group.iloc[run[0]],
                            group.iloc[run[-1]],
                            len(run)
                        )
                    )

                run = []

            if is_quiet:
                run.append(idx)

            else:

                if len(run) >= min_run:
                    suspects.append(
                        _suspect_record(
                            str(cell_id),
                            group.iloc[run[0]],
                            group.iloc[run[-1]],
                            len(run)
                        )
                    )

                run = []

        if len(run) >= min_run:
            suspects.append(
                _suspect_record(
                    str(cell_id),
                    group.iloc[run[0]],
                    group.iloc[run[-1]],
                    len(run)
                )
            )

    return suspects


def run_pipeline():

    for path in [
        config.KPI_FILE,
        config.CELLS_FILE,
        config.MAINTENANCE_FILE
    ]:

        if not os.path.exists(path):
            raise FileNotFoundError(
                f"Required CSV not found: {path}"
            )

    cells, maintenance = _read_reference_files()

    conn = _connect()

    try:

        conn.execute(
            "DROP TABLE IF EXISTS kpi_stage"
        )

        conn.execute("""
            CREATE TABLE kpi_stage (
                ingest_seq INTEGER,
                ts TEXT,
                cell_id TEXT,
                dl_bytes_total REAL,
                prb_util REAL,
                rrc_conn REAL,
                drop_calls REAL,
                call_attempts REAL,
                avail_sec REAL
            )
        """)

        conn.commit()

        # Read KPI data in chunks and prepare chunks
        # using multiple workers.
        reader = pd.read_csv(
            config.KPI_FILE,
            chunksize=config.CHUNK_SIZE
        )

        with ThreadPoolExecutor(
            max_workers=config.WORKERS
        ) as pool:

            for prepared in pool.map(
                _prepare_chunk, reader
            ):

                prepared["ts"] = prepared["ts"].dt.strftime(
                    "%Y-%m-%d %H:%M:%S"
                )

                prepared.to_sql(
                    "kpi_stage",
                    conn,
                    if_exists="append",
                    index=False
                )

        conn.commit()

        # R1: keep highest ingest_seq for each cell and timestamp.
        dedup = pd.read_sql_query("""
            SELECT ingest_seq, ts, cell_id, dl_bytes_total,
                   prb_util, rrc_conn, drop_calls,
                   call_attempts, avail_sec
            FROM (
                SELECT *,
                    ROW_NUMBER() OVER (
                        PARTITION BY cell_id, ts
                        ORDER BY ingest_seq DESC
                    ) AS rn
                FROM kpi_stage
            )
            WHERE rn = 1
            ORDER BY cell_id, ts
        """, conn)

    finally:
        conn.close()

    dedup["ts"] = pd.to_datetime(dedup["ts"])

    dedup = dedup.sort_values(
        ["cell_id", "ts", "ingest_seq"]
    ).reset_index(drop=True)

    # R3: calculate traffic from running-counter differences.
    previous = dedup.groupby(
        "cell_id"
    )["dl_bytes_total"].shift(1)

    delta = (
        dedup["dl_bytes_total"] - previous
    )

    dedup["traffic_delta_bytes"] = delta.where(
        previous.notna() & (delta >= 0),
        dedup["dl_bytes_total"]
    )

    # First reading for each cell = zero traffic.
    dedup.loc[
        previous.isna(),
        "traffic_delta_bytes"
    ] = 0

    # Counter reset: use current counter value.
    dedup["traffic_gb"] = (
        dedup["traffic_delta_bytes"].fillna(0)
        / 1_000_000_000
    )

    # R4: only explicit zero availability means down.
    dedup["is_down"] = (
        dedup["avail_sec"].eq(0).fillna(False)
    )

    # Detect cell downtime.
    cell_events = _detect_cell_events(dedup)

    # Merge cell events into site incidents.
    incidents = _merge_site_incidents(
        pd.DataFrame(cell_events),
        cells,
        maintenance
    ) if cell_events else []

    # Detect provisional sleeping-cell suspects.
    suspects = _detect_sleeping_suspects(dedup)

    # Save results to SQLite.
    os.makedirs(
        os.path.dirname(config.DATABASE_PATH) or ".",
        exist_ok=True
    )

    out = sqlite3.connect(
        config.DATABASE_PATH
    )

    try:

        dedup.to_sql(
            "kpi_clean",
            out,
            if_exists="replace",
            index=False
        )

        incident_columns = [
            "site_id", "start", "end",
            "duration_intervals", "cells",
            "classification", "maintenance_tickets"
        ]

        suspect_columns = [
            "cell_id", "start", "end",
            "intervals", "evidence"
        ]

        pd.DataFrame(
            incidents,
            columns=incident_columns
        ).to_sql(
            "incidents",
            out,
            if_exists="replace",
            index=False
        )

        pd.DataFrame(
            suspects,
            columns=suspect_columns
        ).to_sql(
            "sleeping_suspects",
            out,
            if_exists="replace",
            index=False
        )

        cells.to_sql(
            "cells",
            out,
            if_exists="replace",
            index=False
        )

        maintenance.to_sql(
            "maintenance",
            out,
            if_exists="replace",
            index=False
        )

        out.commit()

    finally:
        out.close()

    # Calculate summary statistics.
    with open(
        config.KPI_FILE,
        encoding="utf-8"
    ) as file:

        raw_rows = sum(
            1 for _ in file
        ) - 1

    summary = {
        "raw_rows": int(raw_rows),

        "clean_rows": int(
            len(dedup)
        ),

        "duplicates_removed": int(
            max(0, raw_rows - len(dedup))
        ),

        "cells": int(
            dedup["cell_id"].nunique()
        ),

        "total_traffic_gb": round(
            float(dedup["traffic_gb"].sum()), 2
        ),

        "mean_prb_percent": round(
            float(dedup["prb_util"].mean()), 2
        ),

        "incidents": len(incidents),

        "planned_incidents": sum(
            1 for item in incidents
            if item["classification"] == "Planned"
        ),

        "unplanned_incidents": sum(
            1 for item in incidents
            if item["classification"] == "Unplanned"
        ),

        "sleeping_suspects": len(suspects),

        "workers": config.WORKERS,

        "late_tolerance_hours_configured": (
            config.LATE_TOLERANCE_HOURS
        )
    }

    return summary


def _suspect_record(
    cell_id, first, last, count
):

    return {
        "cell_id": cell_id,

        "start": first["ts"],

        "end": last["ts"],

        "intervals": int(count),

        "evidence": (
            "Available throughout; RRC connections = 0; "
            f"traffic delta = 0 for {count} consecutive "
            "5-minute intervals."
        )
    }
