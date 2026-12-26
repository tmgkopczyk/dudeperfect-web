from fastapi import APIRouter, Request
from fastapi.responses import HTMLResponse

from app.plus import queries
from app.web import render


router = APIRouter(
    prefix="/plus",
    include_in_schema=False,
)

CHANNEL_THEME = "dude-perfect-plus"


@router.get("", response_class=HTMLResponse)
def plus_page(
    request: Request,
    type: str | None = None,
):
    selected = type if type in queries.CONTENT_TYPES else None

    return render(
        request,
        "plus/index.html",
        {
            "channel_theme": CHANNEL_THEME,
            "content_types": queries.CONTENT_TYPES,
            "selected_type": selected,
            "videos": queries.get_plus_videos(content_type=selected),
        },
    )
