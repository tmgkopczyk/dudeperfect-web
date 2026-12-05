from unittest.mock import patch

import pytest
from fastapi.testclient import TestClient

from app.main import app
from app import queries


client = TestClient(app)


def test_overtime_summary():
    summary = queries.get_overtime_summary(563)

    assert summary is not None
    assert summary["id"] == 53
    assert summary["episode_number"] == 52
    assert summary["segment_count"] == 4

    assert [
        segment["display_name"]
        for segment in summary["segments"]
    ] == [
        "Cool Not Cool",
        "Fight Scene",
        "Top 10",
        "Wheel Unfortunate",
    ]

    assert [
        segment["segment_order"]
        for segment in summary["segments"]
    ] == [1, 2, 3, 4]


def test_overtime_summary_not_found():
    assert queries.get_overtime_summary(-1) is None


@pytest.mark.parametrize(
    "video_id,expected_names",
    [
        (
            257,
            [
                "Not Cool Cool",
                "Not Top 10",
                "Wheel Fortunate",
                "Get Un-Crafty",
            ],
        ),
        (285, ["SoFi Stadium Trick Shots"]),
        (305, ["Coby's Space Training"]),
        (306, ["Texas Test", "Trick Shots With Luka"]),
        (337, ["Top 15"]),
    ],
)
def test_overtime_summary_segment_names(
    video_id, expected_names
):
    summary = queries.get_overtime_summary(video_id)

    assert summary is not None

    names = [
        segment["display_name"]
        for segment in summary["segments"]
    ]

    assert all(name in names for name in expected_names)


@pytest.mark.parametrize(
    "video_id,episode_id,episode_number",
    [
        (374, 50, "49.5"),
        (386, 52, "250"),
        (563, 53, "52"),
    ],
)
def test_overtime_episode_identifiers(
    video_id, episode_id, episode_number
):
    summary = queries.get_overtime_summary(video_id)

    assert summary["id"] == episode_id
    assert str(summary["episode_number"]) == episode_number


def test_video_overtime_summary():
    response = client.get("/videos/563")

    assert response.status_code == 200

    html = response.text

    assert "Overtime Overview" in html
    assert "Episode Segments" in html
    assert "/overtime/episodes/53" in html

    for name in [
        "Cool Not Cool",
        "Fight Scene",
        "Top 10",
        "Wheel Unfortunate",
    ]:
        assert name in html

    assert "Mini Boat Motor" not in html
    assert "Dress as a pirate at a Pirates game" not in html


def test_video_uses_lightweight_overtime_summary():
    with patch(
        "app.main.queries.get_overtime_view",
        side_effect=AssertionError(
            "Video page called detailed Overtime query"
        ),
    ) as full_query:

        with patch(
            "app.main.queries.get_overtime_summary",
            wraps=queries.get_overtime_summary,
        ) as summary_query:

            response = client.get("/videos/563")

            assert response.status_code == 200
            summary_query.assert_called_once_with(563)
            full_query.assert_not_called()


def test_overtime_episode_detail():
    response = client.get("/overtime/episodes/53")

    assert response.status_code == 200

    html = response.text

    assert "Mini Boat Motor" in html
    assert "Blackbeard" in html
    assert "Dress as a pirate at a Pirates game" in html
    assert "/videos/563#overtime" in html


def test_overtime_episode_not_found():
    response = client.get("/overtime/episodes/999999999")

    assert response.status_code == 404


def test_api_video_retains_full_overtime_data():
    with patch(
        "app.api.queries.get_overtime_view",
        wraps=queries.get_overtime_view,
    ) as full_query:

        response = client.get("/api/videos/563")

        assert response.status_code == 200
        full_query.assert_called_once_with(563)

    data = response.json()

    assert data["video"]["id"] == 563
    assert data["overtime"] is not None
    assert len(data["overtime"]["segments"]) == 4

    assert "Mini Boat Motor" in response.text
    assert "Blackbeard" in response.text
    assert "Dress as a pirate at a Pirates game" in response.text
