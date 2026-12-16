import os


def pg_conn_params(application_name: str) -> dict:
    missing = [n for n in ("POSTGRES_DB", "PIPELINE_PASSWORD") if not os.environ.get(n)]
    if missing:
        raise RuntimeError(
            f"missing env {', '.join(missing)}: run `set -a; source .env; set +a` first"
        )
    return {
        "host": os.environ.get("WAREHOUSE_HOST", "localhost"),
        "port": int(os.environ.get("WAREHOUSE_PORT", "5432")),
        "dbname": os.environ["POSTGRES_DB"],
        "user": os.environ.get("WAREHOUSE_USER", "pipeline"),
        "password": os.environ["PIPELINE_PASSWORD"],
        "application_name": application_name,
        "connect_timeout": 10,
        # Spark hands timestamps to Python as naive UTC datetimes; Postgres reads a
        # naive value in the session time zone, so the session must be UTC
        "options": "-c timezone=UTC",
    }
