import pytest
from fastapi.testclient import TestClient

from app import main
from app.gaming import queries as gaming
from app.main import app
from app.outdoors import queries as outdoors
from app.plus import queries as plus


client = TestClient(app)

TRIP = {
    "id": 5,
    "youtube_video_id": "test",
    "title": "Test trip",
    "published_at": None,
    "duration_seconds": 60,
    "activity": "Hunting",
    "places": [{"name": "Colorado", "flag": "🇺🇸"}],
    "people": [
        {"name": "Tyler Toney", "slug": "tyler-toney"},
        {"name": "A Guest", "slug": None},
    ],
    "animals": [
        {"name": "Elk", "caught": True},
        {"name": "Turkey", "caught": False},
        {"name": "Bass", "caught": None},
    ],
}


def test_outdoors_page_shows_where_who_and_catch(monkeypatch):
    monkeypatch.setattr(outdoors, "get_trips", lambda: [TRIP])
    html = client.get("/outdoors").text

    assert 'data-channel-theme="dude-perfect-outdoors"' in html
    assert "Colorado 🇺🇸" in html
    assert 'href="/player/tyler-toney"' in html
    assert "A Guest" in html
    assert "Elk (caught ✅)" in html
    assert "Turkey (not caught)" in html
    assert "Bass (catch not confirmed yet)" in html


@pytest.mark.parametrize(
    "query, expected",
    [("", None), ("?type=bloopers", "bloopers"), ("?type=nonsense", None)],
)
def test_plus_type_filter(monkeypatch, query, expected):
    calls = []
    monkeypatch.setattr(
        plus,
        "get_plus_videos",
        lambda content_type: calls.append(content_type) or [],
    )

    assert client.get(f"/plus{query}").status_code == 200
    assert calls == [expected]


def test_channel_details_are_none_when_empty(monkeypatch):
    monkeypatch.setattr(plus, "get_bonus_videos", lambda _: [])
    monkeypatch.setattr(gaming, "get_games_for_video", lambda _: [])
    monkeypatch.setattr(outdoors, "get_trip", lambda _: None)

    for channel_id in (None, 1, 2, 3, 5):
        assert main.get_channel_details(
            {"id": 1, "channel_id": channel_id}
        ) is None


def test_games_page_lists_most_played_first(monkeypatch):
    def game(slug, title, count):
        return {
            "slug": slug,
            "title": title,
            "video_count": count,
            "first_played_at": None,
            "last_played_at": None,
            "latest_youtube_video_id": "test",
        }

    monkeypatch.setattr(
        gaming,
        "get_games",
        lambda: [game("a", "Game A", 1), game("b", "Game B", 5)],
    )
    html = client.get("/gaming/games").text

    assert html.index("Game B") < html.index("Game A")
    assert "/gaming/videos?game=b" in html


def test_outdoors_map_groups_pins_and_lists_unmapped(monkeypatch):
    def trip(video_id, places):
        return {**TRIP, "id": video_id, "title": f"Trip {video_id}", "places": places}

    colorado = {"name": "Colorado", "flag": None, "latitude": 39.0, "longitude": -105.5}
    ranch = {"name": "Ranch", "flag": None, "latitude": None, "longitude": None}
    trips = [trip(1, [colorado]), trip(2, [colorado, ranch]), trip(3, [ranch]), trip(4, [])]

    pins, unmapped = outdoors.group_trips_by_pin(trips)
    assert [[t["id"] for t in pin["trips"]] for pin in pins] == [[1, 2]]
    assert [t["id"] for t in unmapped] == [3, 4]

    monkeypatch.setattr(outdoors, "get_trips", lambda: trips)
    response = client.get("/outdoors/map")
    assert response.status_code == 200
    assert "Not on the map yet" in response.text
    assert '"url": "/videos/1"' in response.text
