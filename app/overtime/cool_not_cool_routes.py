"""Pages under /overtime/cool-not-cool."""

from math import ceil
from urllib.parse import urlencode

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import HTMLResponse

from app.overtime import cool_not_cool as cnc
from app.web import render

router = APIRouter(prefix="/cool-not-cool", include_in_schema=False)

PAGE_SIZE = 25
MIN_SAMPLE = 5  # keeps one-off guests from topping the leaderboards


def _int(value: str | None) -> int | None:
    """Blank form fields arrive as '', which int | None would reject."""
    if value and value.isascii() and value.isdigit() and len(value) < 10:
        return int(value)
    return None


@router.get("", response_class=HTMLResponse)
def cool_not_cool_page(
    request: Request,
    q: str | None = None,
    presenter: str | None = None,
    voter: str | None = None,
    vote: str | None = None,
    verdict: str | None = None,
    sort: str | None = None,
    page: str | None = None,
):
    voter_id = _int(voter)
    filters = {
        "q": (q or "").strip() or None,
        "presenter": _int(presenter),
        "voter": voter_id,
        "vote": vote if voter_id is not None and vote in cnc.VOTES else None,
        "verdict": verdict if verdict in (*cnc.VERDICTS, "none") else None,
        "sort": sort if sort in cnc.SORTS else "newest",
    }
    page_number = max(_int(page) or 1, 1)

    def fetch(number):
        return cnc.list_items(
            q=filters["q"],
            presenter_id=filters["presenter"],
            voter_id=filters["voter"],
            vote=filters["vote"],
            overall=filters["verdict"],
            sort=filters["sort"],
            limit=PAGE_SIZE,
            offset=(number - 1) * PAGE_SIZE,
        )

    items, total = fetch(page_number)
    page_count = max(ceil(total / PAGE_SIZE), 1)
    if page_number > page_count:
        page_number = page_count
        items, total = fetch(page_number)

    presenters, voters = cnc.get_people()

    return render(
        request,
        "overtime/cool_not_cool/index.html",
        {
            "overview": cnc.get_overview(),
            "items": items,
            "total": total,
            "page": page_number,
            "page_count": page_count,
            "filters": filters,
            "query_string": urlencode(
                {k: v for k, v in filters.items() if v is not None}
            ),
            "presenters": presenters,
            "voters": voters,
            "votes": cnc.VOTES,
            "verdicts": cnc.VERDICTS,
            "min_sample": MIN_SAMPLE,
            "top_presenters": cnc.get_presenter_leaderboard(MIN_SAMPLE),
            "top_voters": cnc.get_voter_leaderboard(MIN_SAMPLE),
            "agreement": cnc.get_voter_agreement(MIN_SAMPLE),
        },
    )


@router.get("/items/{item_id}", response_class=HTMLResponse)
def cool_not_cool_item_page(request: Request, item_id: int):
    item = cnc.get_item(item_id)
    if not item:
        raise HTTPException(status_code=404)

    return render(request, "overtime/cool_not_cool/item.html", {"item": item})


@router.get("/players/{player_id}", response_class=HTMLResponse)
def cool_not_cool_player_page(request: Request, player_id: int):
    player = cnc.get_player(player_id)
    if not player:
        raise HTTPException(status_code=404)

    coolest, least_cool = [], []
    if player["presenter"]:
        coolest, _ = cnc.list_items(presenter_id=player_id, sort="coolest", limit=5)
        least_cool, _ = cnc.list_items(
            presenter_id=player_id, sort="least_cool", limit=5
        )

    return render(
        request,
        "overtime/cool_not_cool/player.html",
        {
            "player": player,
            "coolest": [i for i in coolest if i["cool_votes"] > i["not_cool_votes"]],
            "least_cool": [
                i for i in least_cool if i["not_cool_votes"] > i["cool_votes"]
            ],
        },
    )
