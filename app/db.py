import os

from dotenv import load_dotenv
from sqlalchemy import create_engine
from sqlalchemy.engine import Engine
from sqlalchemy.engine.url import URL

load_dotenv()

ENVIRONMENT = os.getenv("CURRENT_ENVIRONMENT", "")

EXPECTED_DATABASES = {
    "production": {
        "DB_HOST": "postgres",
        "DB_PORT": "5432",
        "DB_NAME": "dudeperfect",
    },
    "development": {
        "DB_HOST": "db",
        "DB_PORT": "5432",
        "DB_NAME": "dudeperfect_dev",
        "DB_USER": "dudeperfect_dev",
    },
    "testing": {
        "DB_HOST": "db",
        "DB_PORT": "5432",
        "DB_NAME": "dudeperfect_test",
        "DB_USER": "dudeperfect_test",
    },
}

if ENVIRONMENT not in EXPECTED_DATABASES:
    raise RuntimeError(
        "CURRENT_ENVIRONMENT must explicitly be "
        "production, development, or testing"
    )

for key, expected in EXPECTED_DATABASES[ENVIRONMENT].items():
    if os.getenv(key) != expected:
        raise RuntimeError(
            f"Unsafe database configuration: "
            f"{key} must be {expected!r} "
            f"in {ENVIRONMENT}"
        )

for key in ("DB_USER", "DB_PASSWORD"):
    if not os.getenv(key):
        raise RuntimeError(
            f"Required database setting missing: {key}"
        )

DATABASE_URL = URL.create(
    drivername="postgresql+psycopg",
    username=os.environ["DB_USER"],
    password=os.environ["DB_PASSWORD"],
    host=os.environ["DB_HOST"],
    port=int(os.environ["DB_PORT"]),
    database=os.environ["DB_NAME"],
)

engine: Engine = create_engine(
    DATABASE_URL,
    pool_pre_ping=True,
    future=True,
)
