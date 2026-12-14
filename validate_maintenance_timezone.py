
import pandas as pd
import sqlite3

conn = sqlite3.connect("outputs/noc.db")

incidents = pd.read_sql_query("SELECT * FROM incidents", conn)
maintenance = pd.read_csv("data/raw/maintenance.csv")

# Incident timestamps are UTC (stored without timezone information).
incidents["start"] = (
    pd.to_datetime(incidents["start"], utc=True)
    .dt.tz_localize(None)
)
incidents["end"] = (
    pd.to_datetime(incidents["end"], utc=True)
    .dt.tz_localize(None)
)

# Maintenance timestamps are IST. Convert them to UTC.
maintenance["start_ist"] = (
    pd.to_datetime(maintenance["start_ist"])
    .dt.tz_localize("Asia/Kolkata")
    .dt.tz_convert("UTC")
    .dt.tz_localize(None)
)
maintenance["end_ist"] = (
    pd.to_datetime(maintenance["end_ist"])
    .dt.tz_localize("Asia/Kolkata")
    .dt.tz_convert("UTC")
    .dt.tz_localize(None)
)

planned = []
partial = []
unmatched = []

for _, incident in incidents.iterrows():

    matches = maintenance[
        maintenance["site_id"] == incident["site_id"]
    ]

    full_match = matches[
        (matches["start_ist"] <= incident["start"]) &
        (matches["end_ist"] >= incident["end"])
    ]

    overlap = matches[
        (matches["start_ist"] <= incident["end"]) &
        (matches["end_ist"] >= incident["start"])
    ]

    if not full_match.empty:
        for _, ticket in full_match.iterrows():
            planned.append({
                "site_id": incident["site_id"],
                "incident_start": incident["start"],
                "incident_end": incident["end"],
                "ticket": ticket["ticket"]
            })

    elif not overlap.empty:
        for _, ticket in overlap.iterrows():
            partial.append({
                "site_id": incident["site_id"],
                "incident_start": incident["start"],
                "incident_end": incident["end"],
                "ticket": ticket["ticket"]
            })

    else:
        unmatched.append(incident["site_id"])

print("\nTIMEZONE-CORRECTED MAINTENANCE VALIDATION")
print("========================================")
print("Total incidents:", len(incidents))
print("Fully covered (Planned):", len(planned))
print("Partially overlapping:", len(partial))
print("No maintenance overlap:", len(unmatched))

print("\nPLANNED INCIDENTS:")
print(pd.DataFrame(planned).to_string(index=False))

print("\nPARTIAL OVERLAPS:")
print(pd.DataFrame(partial).to_string(index=False))

print("\nNO OVERLAP:")
print(unmatched)

conn.close()
