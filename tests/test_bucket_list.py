from unittest.mock import patch
from urllib.parse import urlparse
from xml.etree import ElementTree as ET

import pytest
from fastapi.testclient import TestClient

from app.main import app
from app import queries
from app.bucket_list.queries import (
    get_bucket_list_episodes,
    get_bucket_list_episode,
)
from app.sitemap import BASE_URL


client = TestClient(app)

EMPTY_MESSAGE = (
    "No Bucket List tasks are currently "
    "recorded for this episode."
)

EPISODES = [
    (1, 1, 227),
    (2, 2, 267),
    (3, 3, 276),
    (4, 4, 281),
    (5, 6, 418),
    (6, 5, 339),
]


def test_bucket_list_archive_query():
    episodes = get_bucket_list_episodes()

    identifiers = [
        (
            episode["episode_number"],
            episode["id"],
            episode["video_id"],
        )
        for episode in episodes
    ]

    for expected in EPISODES:
        assert expected in identifiers

    assert identifiers == sorted(identifiers)


@pytest.mark.parametrize(
    "number,episode_id,video_id",
    EPISODES,
)
def test_bucket_list_summary(
    number,
    episode_id,
    video_id,
):
    summary = queries.get_bucket_list_summary(video_id)
    detail = get_bucket_list_episode(episode_id)

    assert summary is not None
    assert detail is not None

    assert summary["id"] == episode_id
    assert summary["episode_number"] == number
    assert summary["location"] == detail["location"]
    assert summary["task_count"] == len(detail["tasks"])

    assert "tasks" not in summary


def test_bucket_list_summary_not_found():
    assert queries.get_bucket_list_summary(-1) is None


def test_bucket_list_episode_not_found():
    assert get_bucket_list_episode(-1) is None


def test_bucket_list_archive_page():
    response = client.get("/bucket-list")

    assert response.status_code == 200

    for episode in get_bucket_list_episodes():
        assert (
            f'/bucket-list/episodes/{episode["id"]}'
            in response.text
        )


@pytest.mark.parametrize(
    "number,episode_id,video_id",
    EPISODES,
)
def test_bucket_list_episode_page(
    number,
    episode_id,
    video_id,
):
    detail = get_bucket_list_episode(episode_id)

    response = client.get(
        f"/bucket-list/episodes/{episode_id}"
    )

    assert response.status_code == 200
    assert f"/videos/{video_id}#bucket-list" in response.text

    assert (
        EMPTY_MESSAGE in response.text
    ) == (not detail["tasks"])


def test_bucket_list_completion_notes():
    response = client.get("/bucket-list/episodes/1")

    assert response.status_code == 200
    assert "Wakeboard behind the ship" in response.text
    assert "request denied" in response.text


def test_bucket_list_episode_page_not_found():
    response = client.get(
        "/bucket-list/episodes/999999999"
    )

    assert response.status_code == 404


@pytest.mark.parametrize(
    "number,episode_id,video_id",
    EPISODES,
)
def test_video_uses_bucket_list_summary(
    number,
    episode_id,
    video_id,
):
    with patch(
        "app.main.queries.get_bucket_list_view",
        side_effect=AssertionError(
            "Detailed Bucket List query called"
        ),
    ) as full_query:

        with patch(
            "app.main.queries.get_bucket_list_summary",
            wraps=queries.get_bucket_list_summary,
        ) as summary_query:

            response = client.get(f"/videos/{video_id}")

            summary_query.assert_called_once_with(video_id)
            full_query.assert_not_called()

    assert response.status_code == 200
    assert "Bucket List Overview" in response.text

    assert (
        f"/bucket-list/episodes/{episode_id}"
        in response.text
    )


def test_video_excludes_detailed_bucket_list_tasks():
    response = client.get("/videos/227")

    assert response.status_code == 200
    assert "Wakeboard behind the ship" not in response.text


def test_non_bucket_list_video():
    response = client.get("/videos/1")

    assert response.status_code == 200
    assert "Bucket List Overview" not in response.text


@pytest.mark.parametrize(
    "number,episode_id,video_id",
    EPISODES,
)
def test_bucket_list_api_compatibility(
    number,
    episode_id,
    video_id,
):
    detail = get_bucket_list_episode(episode_id)

    with patch(
        "app.api.queries.get_bucket_list_summary",
        side_effect=AssertionError(
            "API called lightweight summary query"
        ),
    ) as summary_query:

        response = client.get(f"/api/videos/{video_id}")

        summary_query.assert_not_called()

    assert response.status_code == 200

    data = response.json()

    assert data["video"]["id"] == video_id

    if not detail["tasks"]:
        assert data["bucket_list"] is None
        return

    bucket_list = data["bucket_list"]

    assert set(bucket_list) == {
        "episode_number",
        "tasks",
    }

    assert bucket_list["episode_number"] == number

    expected_tasks = [
        {
            key: task[key]
            for key in (
                "task_order",
                "task_text",
                "completed",
                "completion_note",
            )
        }
        for task in detail["tasks"]
    ]

    assert bucket_list["tasks"] == expected_tasks


def test_bucket_list_homepage_navigation():
    response = client.get("/")

    assert response.status_code == 200
    assert "/bucket-list" in response.text
    assert "<h3>Bucket List</h3>" in response.text


def test_bucket_list_sitemap():
    response = client.get("/sitemap.xml")

    assert response.status_code == 200

    root = ET.fromstring(response.content)

    namespace = {
        "sm": "http://www.sitemaps.org/schemas/sitemap/0.9"
    }

    urls = [
        element.text
        for element in root.findall(
            "sm:url/sm:loc",
            namespace,
        )
    ]

    expected = {
        f"{BASE_URL}/bucket-list",
        *[
            f'{BASE_URL}/bucket-list/episodes/{episode["id"]}'
            for episode in get_bucket_list_episodes()
        ],
    }

    actual = [
        url for url in urls
        if urlparse(url).path.startswith("/bucket-list")
    ]

    assert set(actual) == expected
    assert len(actual) == len(expected)
