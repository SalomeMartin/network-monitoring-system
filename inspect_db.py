import sqlite3

conn = sqlite3.connect("outputs/noc.db")

print("DATABASE TABLES")
print("================")
print(conn.execute(
    "SELECT name FROM sqlite_master WHERE type='table'"
).fetchall())

print("\nKPI CLEAN COLUMNS")
print("=================")
for column in conn.execute("PRAGMA table_info(kpi_clean)"):
    print(column)

print("\nKPI ROW COUNT")
print("=============")
print(conn.execute(
    "SELECT COUNT(*) FROM kpi_clean"
).fetchone()[0])

print("\nINCIDENT COLUMNS")
print("================")
for column in conn.execute("PRAGMA table_info(incidents)"):
    print(column)

conn.close()