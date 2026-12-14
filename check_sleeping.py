
import sqlite3
import pandas as pd

conn = sqlite3.connect("outputs/noc.db")

suspects = pd.read_sql_query(
    "SELECT * FROM sleeping_suspects",
    conn
)

cells = pd.read_csv("data/raw/cells.csv")

print("SLEEPING CELL VALIDATION")
print("========================")

print("Total suspect periods:", len(suspects))
print("Unique suspected cells:", suspects["cell_id"].nunique())

print("\nSuspect duration summary:")
print(suspects["intervals"].describe())

print("\nTop 15 longest suspect periods:")
print(
    suspects.sort_values(
        "intervals", ascending=False
    ).head(15).to_string(index=False)
)

print("\nDecommissioned suspected cells:")

if "status" in cells.columns:
    result = suspects.merge(
        cells[["cell_id", "status", "decommissioned_at"]],
        on="cell_id",
        how="left"
    )

    print(
        result[
            result["status"].astype(str).str.lower()
            == "decommissioned"
        ].to_string(index=False)
    )
else:
    print("Status column not available.")

conn.close()
