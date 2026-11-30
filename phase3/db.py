import os
import psycopg2

def get_connection():
    """Open a new connection to the PostgreSQL container from Phase 2."""
    return psycopg2.connect(
        host=os.environ.get("DB_HOST", "localhost"),
        port=os.environ.get("DB_PORT", "8080"),
        dbname=os.environ.get("DB_NAME", "cs236db"),
        user=os.environ.get("DB_USER", "admin"),
        password=os.environ["DB_PASSWORD"],
    )