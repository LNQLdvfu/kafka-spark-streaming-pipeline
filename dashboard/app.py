import psycopg2
from dotenv import load_dotenv
import os
from sinks.redis_cache import get_cached_revenue, set_cached_revenue

load_dotenv()

PG_HOST = "localhost"
PG_PORT = os.getenv("POSTGRES_PORT", "5433")
PG_DB = os.getenv("POSTGRES_DB", "streaming_db")
PG_USER = os.getenv("POSTGRES_USER")
PG_PASSWORD = os.getenv("POSTGRES_PASSWORD")


def query_postgres(region: str) -> dict:
    conn = psycopg2.connect(
        host=PG_HOST, port=PG_PORT, dbname=PG_DB,
        user=PG_USER, password=PG_PASSWORD,
    )
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT window_start, window_end, total_revenue, txn_count
                FROM revenue_by_window
                WHERE region = %s
                ORDER BY window_start DESC
                LIMIT 1;
                """,
                (region,),
            )
            row = cur.fetchone()
            if row is None:
                return {}
            return {
                "window_start": str(row[0]),
                "window_end": str(row[1]),
                "total_revenue": float(row[2]),
                "txn_count": row[3],
            }
    finally:
        conn.close()


def get_revenue(region: str) -> dict:
    cached, hit = get_cached_revenue(region)
    if hit:
        print(f"[cache hit] {region}")
        return cached

    print(f"[cache miss] {region} -> query Postgres")
    data = query_postgres(region)
    if data:
        set_cached_revenue(region, data)
    return data


if __name__ == "__main__":
    for region in ["North", "South", "East", "West"]:
        print(region, "->", get_revenue(region))