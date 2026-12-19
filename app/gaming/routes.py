import math

from fastapi import APIRouter, Request
from fastapi.responses import HTMLResponse

from app.gaming import queries
from app.web import render


router = APIRouter(
    prefix="/gaming",
    include_in_schema=False,
)

CHANNEL_THEME = "dude-perfect-gaming"
PER_PAGE = 50


@router.get("", response_class=HTMLResponse)
def gaming_page(request: Request):
    return render(
        request,
        "gaming/index.html",
        {
            "channel_theme": CHANNEL_THEME,
            "stats": queries.get_gaming_stats(),
            "latest_videos": queries.get_gaming_videos(
                limit=6
            ),
        },
    )


@router.get("/videos", response_class=HTMLResponse)
def gaming_videos_page(
    request: Request,
    q: str | None = None,
    page: int = 1,
):
    q = q.strip() if q else None
    q = q or None

    total = queries.get_gaming_video_count(q=q)
    total_pages = max(1, math.ceil(total / PER_PAGE))

    page = max(1, min(page, total_pages))

    videos = queries.get_gaming_videos(
        limit=PER_PAGE,
        offset=(page - 1) * PER_PAGE,
        q=q,
    )

    return render(
        request,
        "gaming/videos.html",
        {
            "channel_theme": CHANNEL_THEME,
            "videos": videos,
            "query": q,
            "page": page,
            "total": total,
            "total_pages": total_pages,
        },
    )