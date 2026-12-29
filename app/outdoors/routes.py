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


@router.get("/map", response_class=HTMLResponse)
def outdoors_map_page(request: Request):
    pins, unmapped = queries.group_trips_by_pin(queries.get_trips())

    # Only what the map script needs, ready to be written as JSON.
    map_pins = [
        {
            "name": pin["name"],
            "latitude": pin["latitude"],
            "longitude": pin["longitude"],
            "trips": [
                {
                    "title": trip["title"],
                    "activity": trip["activity"],
                    "url": str(request.url_for("video_detail", video_id=trip["id"]).path),
                }
                for trip in pin["trips"]
            ],
        }
        for pin in pins
    ]

    return render(
        request,
        "outdoors/map.html",
        {
            "channel_theme": CHANNEL_THEME,
            "pins": pins,
            "map_pins": map_pins,
            "unmapped": unmapped,
        },
    )
