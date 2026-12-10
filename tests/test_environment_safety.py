import os
import subprocess
import sys
from unittest.mock import patch
from xml.etree import ElementTree

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import text

from app.db import ENVIRONMENT, engine
from app.main import app
from app.sitemap import BASE_URL


client = TestClient(app)


def test_environment_is_testing():
    assert ENVIRONMENT == "testing"


def test_database_identity():
    with engine.connect() as conn:
        row = conn.execute(text("""
            SELECT current_database(), current_user
        """)).one()

    assert row[0] == "dudeperfect_test"
    assert row[1] == "dudeperfect_test"


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("CURRENT_ENVIRONMENT", ""),
        ("CURRENT_ENVIRONMENT", "invalid"),
        ("CURRENT_ENVIRONMENT", "production"),
        ("DB_HOST", "postgres"),
        ("DB_HOST", "127.0.0.1"),
        ("DB_PORT", "5433"),
        ("DB_NAME", "dudeperfect"),
        ("DB_NAME", "dudeperfect_dev"),
        ("DB_USER", "dudeperfect_dev"),
        ("DB_USER", "dp_dev_admin"),
        ("DB_PASSWORD", ""),
    ],
)
def test_unsafe_database_configuration_rejected(key, value):
    env = os.environ.copy()
    env[key] = value

    result = subprocess.run(
        [sys.executable, "-c", "import app.db"],
        env=env,
        capture_output=True,
        text=True,
        timeout=15,
    )

    assert result.returncode != 0
    assert "RuntimeError" in result.stderr
    if key == "CURRENT_ENVIRONMENT" and value == "production":
        assert (
            "Unsafe database configuration: "
            "DB_HOST must be 'postgres' in production"
        ) in result.stderr
    else:
        assert key in result.stderr


def test_robots_blocks_all_crawlers():
    response = client.get("/robots.txt")

    assert response.status_code == 200
    assert "User-agent: *" in response.text
    assert "Disallow: /" in response.text.splitlines()
    assert "Sitemap:" not in response.text


@pytest.mark.parametrize(
    "path",
    [
        "/",
        "/robots.txt",
        "/sitemap.xml",
        "/contact",
        "/nonexistent-environment-test-page",
    ],
)
def test_non_production_robots_header(path):
    response = client.get(path)

    assert response.headers.get("X-Robots-Tag") == (
        "noindex, nofollow, noarchive"
    )


def test_sitemap_uses_testing_base_url():
    response = client.get("/sitemap.xml")

    assert response.status_code == 200
    assert BASE_URL == "http://testserver"

    root = ElementTree.fromstring(response.content)

    locations = root.findall(
        ".//{http://www.sitemaps.org/schemas/sitemap/0.9}loc"
    )

    assert locations

    for location in locations:
        assert location.text.startswith(BASE_URL + "/")
        assert "dudeperfectfanarchive.com" not in location.text


def test_contact_page_is_preview_only():
    response = client.get("/contact")

    assert response.status_code == 200
    assert "Contact form preview only" in response.text
    assert "challenges.cloudflare.com/turnstile" not in response.text
    assert 'class="cf-turnstile"' not in response.text
    assert "disabled" in response.text


@pytest.mark.parametrize("website", ["", "honeypot"])
def test_contact_delivery_blocked(website):
    with patch("app.main.requests.post") as external_post:
        response = client.post(
            "/contact/submit",
            data={
                "name": "Environment Safety Test",
                "email": "test@example.invalid",
                "message": "This message must never be delivered.",
                "website": website,
                "cf-turnstile-response": "test-token",
            },
        )

        assert response.status_code == 403
        assert "Contact delivery is disabled" in response.text

        external_post.assert_not_called()
