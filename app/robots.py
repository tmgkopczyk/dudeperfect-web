from fastapi import APIRouter, Response

from app.db import ENVIRONMENT


router = APIRouter(include_in_schema=False)


PRODUCTION_ROBOTS_TXT = """User-agent: *

# Internal/application endpoints
Disallow: /api/
Disallow: /contact/submit

# Avoid crawling search-result combinations
Disallow: /search?

Sitemap: https://dudeperfectfanarchive.com/sitemap.xml
"""


NON_PRODUCTION_ROBOTS_TXT = """User-agent: *
Disallow: /
"""


@router.get("/robots.txt")
def robots():
    content = (
        PRODUCTION_ROBOTS_TXT
        if ENVIRONMENT == "production"
        else NON_PRODUCTION_ROBOTS_TXT
    )

    return Response(
        content=content,
        media_type="text/plain",
        headers={
            "Cache-Control": "no-cache, no-store, must-revalidate",
            "Pragma": "no-cache",
            "Expires": "0",
        },
    )
