import pandas as pd
import sqlite3

kpi = pd.read_csv(
    "data/raw/kpi_5min.csv",
    usecols=["cell_id", "ts"]
)

print("ORIGINAL KPI TIMESTAMPS")
print(kpi[kpi["cell_id"].astype(str).str.startswith("MH5893")].head(10).to_string(index=False))

conn = sqlite3.connect("outputs/noc.db")
incident = pd.read_sql_query(
    "SELECT * FROM incidents WHERE site_id = 'MH5893'",
    conn
)

print("\nMH5893 INCIDENT")
print(incident.to_string(index=False))
conn.close()