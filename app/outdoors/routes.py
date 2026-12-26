from fastapi import APIRouter, Request
from fastapi.responses import HTMLResponse

from app.outdoors import queries
from app.web import render


router = APIRouter(
    prefix="/outdoors",
    include_in_schema=False,
)

CHANNEL_THEME = "dude-perfect-outdoors"


@router.get("", response_class=HTMLResponse)
def outdoors_page(request: Request):
    return render(
        request,
        "outdoors/index.html",
        {
            "channel_theme": CHANNEL_THEME,
            "trips": queries.get_trips(),
        },
    )
