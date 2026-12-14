
import pandas as pd
import sqlite3

conn = sqlite3.connect("outputs/noc.db")

incidents = pd.read_sql_query("SELECT * FROM incidents", conn)
maintenance = pd.read_csv("data/raw/maintenance.csv")

# Convert timestamps
incidents["start"] = pd.to_datetime(incidents["start"])
incidents["end"] = pd.to_datetime(incidents["end"])

maintenance["start_ist"] = pd.to_datetime(maintenance["start_ist"])
maintenance["end_ist"] = pd.to_datetime(maintenance["end_ist"])

planned_matches = []
unmatched = []

for _, incident in incidents.iterrows():

    matches = maintenance[
        (maintenance["site_id"] == incident["site_id"]) &
        (maintenance["start_ist"] <= incident["start"]) &
        (maintenance["end_ist"] >= incident["end"])
    ]

    if not matches.empty:
        for _, ticket in matches.iterrows():
            planned_matches.append({
                "site_id": incident["site_id"],
                "incident_start": incident["start"],
                "incident_end": incident["end"],
                "ticket": ticket["ticket"],
                "activity": ticket["activity"]
            })
    else:
        unmatched.append({
            "site_id": incident["site_id"],
            "start": incident["start"],
            "end": incident["end"]
        })

print("TOTAL INCIDENTS:", len(incidents))
print("PLANNED MAINTENANCE MATCHES:", len(planned_matches))
print("INCIDENTS WITHOUT FULL MAINTENANCE MATCH:", len(unmatched))

print("\nPLANNED MATCHES:")
print(pd.DataFrame(planned_matches).to_string(index=False))

print("\nUNMATCHED INCIDENTS:")
print(pd.DataFrame(unmatched).to_string(index=False))

conn.close()
