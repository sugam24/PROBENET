import os
from pathlib import Path

from dotenv import load_dotenv
from sqlalchemy import create_engine
from sqlalchemy.engine import URL, Engine

PROJECT_ROOT = Path(__file__).resolve().parents[3]


def database_url() -> URL:
    """Load the PostgreSQL connection settings shared by the app and migrations."""
    load_dotenv(PROJECT_ROOT / ".env")

    password = os.environ["PROBENET_DB_PASSWORD"]

    return URL.create(
        drivername="postgresql+psycopg",
        username="probenet",
        password=password,
        host=os.environ.get("PROBENET_DB_HOST", "127.0.0.1"),
        port=int(os.environ.get("PROBENET_DB_PORT", "5434")),
        database="probenet",
    )


def get_engine() -> Engine:
    """Create the PostgreSQL database engine."""
    return create_engine(database_url(), pool_pre_ping=True, connect_args={"connect_timeout": 5})
