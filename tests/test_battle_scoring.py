import re
from unittest.mock import patch

from fastapi.testclient import TestClient
from app.main import app

client = TestClient(app)


def get_battle(battle_id):
    response = client.get(f"/api/battles/{battle_id}")
    assert response.status_code == 200
    return response.json()


def get_round(battle, round_order):
    return next(
        r for r in battle["timeline"]
        if r["round_order"] == round_order
    )


def get_player(round_data, name):
    return next(
        p for p in round_data["results"]
        if p["name"] == name
    )


def test_ultimate_mini_games_not_cumulative():
    battle = get_battle(69)

    assert len(battle["timeline"]) == 1

    for round_data in battle["timeline"]:
        assert round_data["cumulative_scoring"] is False

        for player in round_data["results"]:
            assert player["score_delta"] is None


def test_balloon_battle_fractional_stars():
    battle = get_battle(109)
    round_data = get_round(battle, 3)

    assert round_data["cumulative_scoring"] is True
    assert get_player(round_data, "Garrett")["score"] == 1.5
    assert get_player(round_data, "Garrett")["score_delta"] == 0.5
    assert get_player(round_data, "Cory")["score_delta"] == 0.5
    assert get_player(round_data, "Cody")["score_delta"] == 0


def test_balloon_battle_no_stars_awarded():
    battle = get_battle(109)
    round_data = get_round(battle, 8)

    assert all(
        p["score_delta"] == 0
        for p in round_data["results"]
    )


def test_football_battle_tiebreaker():
    battle = get_battle(114)
    round_data = get_round(battle, 13)

    assert round_data["cumulative_scoring"] is True
    assert len(round_data["results"]) == 2

    assert get_player(round_data, "Garrett")["score"] == 4
    assert get_player(round_data, "Garrett")["score_delta"] == 1

    assert get_player(round_data, "Tyler")["score"] == 3
    assert get_player(round_data, "Tyler")["score_delta"] == 0


def test_idiom_battle_star_recipients():
    battle = get_battle(120)

    expected = [
        "Cody",
        "Coby",
        "Garrett",
        "Coby",
        "Cory",
        "Coby",
        "Garrett",
        "Garrett",
        "Tyler",
        "Tyler",
        "Garrett",
    ]

    assert len(battle["timeline"]) == 11

    for round_order, winner in enumerate(expected, start=1):
        round_data = get_round(battle, round_order)

        assert round_data["cumulative_scoring"] is True
        assert len(round_data["results"]) == 5

        for player in round_data["results"]:
            expected_delta = 1 if player["name"] == winner else 0
            assert player["score_delta"] == expected_delta


def test_idiom_battle_elimination_order():
    battle = get_battle(120)
    round_data = get_round(battle, 9)

    assert round_data["name"] == "Steal Your Thunder"

    assert [
        e["name"] for e in round_data["eliminations"]
    ] == ["Cody", "Garrett", "Cory", "Coby"]

    assert [
        e["elimination_order"]
        for e in round_data["eliminations"]
    ] == [1, 2, 3, 4]

    assert get_player(round_data, "Tyler")["score_delta"] == 1


def test_idiom_battle_final_standings():
    battle = get_battle(120)

    assert battle["winner"] == "Garrett"

    assert [
        (p["name"], p["placement"], p["score"])
        for p in battle["final_standings"]
    ] == [
        ("Garrett", 1, 4),
        ("Coby", 2, 3),
        ("Tyler", 3, 2),
        ("Cody", 4, 1),
        ("Cory", 4, 1),
    ]


def test_traditional_team_battle_unchanged():
    battle = get_battle(110)

    assert battle["winner"] == "Cody / Connor (Cody, Connor Harris)"

    for round_data in battle["timeline"]:
        assert round_data["cumulative_scoring"] is False

        for player in round_data["results"]:
            assert player["score_delta"] is None


def test_idiom_battle_html():
    response = client.get("/battles/120")

    assert response.status_code == 200

    html = response.text

    assert "Hold Your Horses" in html
    assert "Steal Your Thunder" in html
    assert "Break A Leg" in html
    assert "Elimination Order" in html
    assert "Eliminated by Tyler" in html
    assert "+1 star earned" in html
    assert "overall" in html
    assert "★" in html
    assert "Final Standings" in html
    assert "/videos/731#battle" in html
    assert html.count("+1 star earned") == 11
    assert not re.search(r">\s*Reward\s*<", html)
    assert not re.search(r"#\d+\s*overall", html)
    assert re.search(r"4th\s+overall", html)


def test_fractional_stars_html():
    response = client.get("/battles/109")

    assert response.status_code == 200
    assert "+0.5 stars earned" in response.text


def test_idiom_video_battle_summary():
    response = client.get("/videos/731")
    assert response.status_code == 200

    html = response.text

    assert "Battle Overview" in html
    assert "Garrett" in html
    assert "/battles/120" in html
    assert "View full battle details" in html

    assert re.search(
        r'Competitors\s*</div>\s*<div[^>]*>\s*5\s*</div>',
        html,
    )

    assert re.search(
        r'Battle rounds\s*</div>\s*<div[^>]*>\s*11\s*</div>',
        html,
    )

    assert "Hold Your Horses" not in html
    assert "Steal Your Thunder" not in html
    assert "Elimination Order" not in html
    assert "Final Standings" not in html
    assert "+1 star earned" not in html


def test_video_page_uses_lightweight_battle_summary():
    with patch(
        "app.main.queries.get_battle_view",
        side_effect=AssertionError(
            "Video page must not load full battle details"
        ),
    ) as full_view:
        response = client.get("/videos/731")

        assert response.status_code == 200
        assert "Battle Overview" in response.text
        full_view.assert_not_called()


def test_idiom_final_standings_html():
    response = client.get("/battles/120")
    assert response.status_code == 200

    html = response.text
    standings = html.split("Final Standings", 1)[1]
    standings = standings.split("</table>", 1)[0]

    rows = re.findall(
        r"<tr\b[^>]*>(.*?)</tr>",
        standings,
        flags=re.S,
    )

    expected = [
        ("1st", "Garrett", "4 stars"),
        ("2nd", "Coby", "3 stars"),
        ("3rd", "Tyler", "2 stars"),
        ("4th", "Cody", "1 star"),
        ("4th", "Cory", "1 star"),
    ]

    assert len(rows) == 6  # Header + five competitors

    for row, (place, name, score) in zip(rows[1:], expected):
        assert place in row
        assert name in row
        assert score in row
