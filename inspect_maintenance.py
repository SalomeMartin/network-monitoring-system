
import pandas as pd

maintenance = pd.read_csv("data/raw/maintenance.csv")

print("MAINTENANCE INSPECTION")
print("======================")

print("Total maintenance records:", len(maintenance))

print("\nFirst 15 records:")
print(maintenance.head(15).to_string(index=False))

print("\nTimestamp range:")
print("Start:", maintenance["start_ist"].min())
print("End:", maintenance["end_ist"].max())

print("\nUnique maintenance sites:", maintenance["site_id"].nunique())

print("\nMaintenance records for MH5893:")
print(
    maintenance[
        maintenance["site_id"] == "MH5893"
    ].to_string(index=False)
)
