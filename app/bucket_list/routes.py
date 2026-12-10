from fastapi import APIRouter, Request, HTTPException
from fastapi.responses import HTMLResponse

from app.bucket_list import queries
from app.web import render


router = APIRouter(
    prefix="/bucket-list",
    include_in_schema=False,
)


@router.get("", response_class=HTMLResponse)
def bucket_list_page(request: Request):
    episodes = queries.get_bucket_list_episodes()

    return render(
        request,
        "bucket_list/index.html",
        {
            "episodes": episodes,
        },
    )


@router.get("/episodes/{episode_id}", response_class=HTMLResponse)
def bucket_list_episode_detail(
    request: Request,
    episode_id: int,
):
    episode = queries.get_bucket_list_episode(episode_id)

    if episode is None:
        raise HTTPException(status_code=404)

    return render(
        request,
        "bucket_list/episodes/detail.html",
        {
            "episode": episode,
            "bucket_list": episode,
        },
    )
