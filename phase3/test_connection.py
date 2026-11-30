from db import get_connection

conn = get_connection()
cur = conn.cursor()

for table in ("nyc", "la", "unified"):
    cur.execute(f"SELECT COUNT(*) FROM {table}")
    print(table, cur.fetchone()[0])

cur.execute("SELECT uid, source, created, zip, status FROM unified LIMIT 3")
for row in cur.fetchall():
    print(row)

cur.close()
conn.close()