
import sqlite3

conn = sqlite3.connect("outputs/noc.db")

query = """
SELECT cell_id, start, end, intervals, evidence
FROM sleeping_suspects
WHERE cell_id = ?
"""

rows = conn.execute(query, ("MH5829-3",)).fetchall()

print("Sleeping-cell records for MH5829-3:")
for row in rows:
    print(row)

conn.close()
