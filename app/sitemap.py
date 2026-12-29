from fastapi import APIRouter, Response
from sqlalchemy import text

from app.db import ENVIRONMENT, engine
import os
from app.queries import list_video_categories

router = APIRouter(include_in_schema=False)

DEFAULT_BASE_URLS = {
    "production": "https://dudeperfectfanarchive.com",
    "development": "http://10.10.10.18:8000",
    "testing": "http://testserver",
}

BASE_URL = os.getenv(
    "SITE_BASE_URL",
    DEFAULT_BASE_URLS[ENVIRONMENT],
).rstrip("/")


@router.get("/sitemap.xml")
def sitemap():
    urls: list[str] = []

    # --- Static pages ---
    urls.extend([
        f"{BASE_URL}/",
        f"{BASE_URL}/videos",
        f"{BASE_URL}/songs",
        f"{BASE_URL}/artists",
        f"{BASE_URL}/videos/categories",
        f"{BASE_URL}/players",
        f"{BASE_URL}/contact",
        f"{BASE_URL}/bucket-list",
        f"{BASE_URL}/gaming",
        f"{BASE_URL}/gaming/games",
        f"{BASE_URL}/outdoors",
        f"{BASE_URL}/outdoors/map",
        f"{BASE_URL}/plus",
    ])

    # --- Category pages (DB-backed slugs) ---
    categories = list_video_categories()

    for cat in categories:
        urls.append(
            f"{BASE_URL}/videos/categories/{cat['slug']}"
        )

    with engine.connect() as conn:
        # --- Videos ---
        for row in conn.execute(text("SELECT id FROM videos")):
            urls.append(f"{BASE_URL}/videos/{row.id}")

        # --- Bucket List episodes ---
        for row in conn.execute(text("""
            SELECT id
            FROM bucket_list_episodes
            ORDER BY episode_number, id
        """)):
            urls.append(
                f"{BASE_URL}/bucket-list/episodes/{row.id}"
            )

        # --- Songs ---
        for row in conn.execute(text("SELECT id FROM songs")):
            urls.append(f"{BASE_URL}/songs/{row.id}")

        # --- Artists ---
        for row in conn.execute(text("SELECT id FROM artists")):
            urls.append(f"{BASE_URL}/artists/{row.id}")

        # --- Players ---
        for row in conn.execute(text("""
            SELECT slug
            FROM players
            WHERE slug IS NOT NULL
        """)):
            urls.append(f"{BASE_URL}/player/{row.slug}")

    return Response(
        content=render_sitemap(urls),
        media_type="application/xml",
    )


def render_sitemap(urls: list[str]) -> str:
    lines = [
        '<?xml version="1.0" encoding="UTF-8"?>',
        '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">',
    ]

    for url in urls:
        lines.append("  <url>")
        lines.append(f"    <loc>{url}</loc>")
        lines.append("  </url>")

    lines.append("</urlset>")

    return "\n".join(lines)