from ingestion.common import warehouse_connection

conn = warehouse_connection()
with conn.cursor() as cur:
    cur.execute("select check_group, check_name, status, detail from observability.obs_pipeline_health order by 1, 2")
    for group, name, status, detail in cur.fetchall():
        print(f"{status:<6} {group:<15} {name:<32} {detail}")
conn.close()
