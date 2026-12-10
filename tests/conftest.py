import os

import pytest


# Validate the testing environment before importing application modules.
EXPECTED_SETTINGS = {
    "CURRENT_ENVIRONMENT": "testing",
    "DB_HOST": "db",
    "DB_PORT": "5432",
    "DB_NAME": "dudeperfect_test",
    "DB_USER": "dudeperfect_test",
}

for key, expected in EXPECTED_SETTINGS.items():
    if os.getenv(key) != expected:
        raise pytest.UsageError(
            f"Unsafe test environment: "
            f"{key} must be {expected!r}. "
            "Run tests using compose.dev.yaml."
        )

if not os.getenv("DB_PASSWORD"):
    raise pytest.UsageError(
        "Testing database password is missing."
    )

FORBIDDEN_SETTINGS = (
    "N8N_WEBHOOK_URL",
    "CONTACT_WEBHOOK_SECRET",
    "TURNSTILE_SECRET",
    "TURNSTILE_SITE_KEY",
)

for key in FORBIDDEN_SETTINGS:
    if os.getenv(key):
        raise pytest.UsageError(
            f"Unsafe test environment: {key} must be empty."
        )
