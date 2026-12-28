"""Queries for the Cool Not Cool section. Place at app/overtime/cool_not_cool.py."""

from sqlalchemy import text

from app.db import engine

VOTES = ("cool", "not_cool", "both", "suspended", "na")
VERDICTS = ("super_cool", "cool", "tie", "not_cool", "super_not_cool")

SORTS = {
    "newest": "oe.episode_number DESC NULLS LAST, os.segment_order, r.item_id",
    "oldest": "oe.episode_number, os.segment_order, r.item_id",
    "coolest": "r.cool_votes - r.not_cool_votes DESC, r.cool_votes DESC, r.item_id",
    "least_cool": "r.cool_votes - r.not_cool_votes, r.not_cool_votes DESC, r.item_id",
    "divisive": (
        "LEAST(r.cool_votes, r.not_cool_votes) DESC, "
        "ABS(r.cool_votes - r.not_cool_votes), r.item_id"
    ),
}

_ITEM_COLUMNS = """
    r.item_id, r.item_name, r.segment_id, r.presenter_id,
    p.name AS presenter_name,
    r.total_votes, r.cool_votes, r.not_cool_votes,
    r.both_votes, r.suspended_votes, r.na_votes, r.overall,
    os.title AS segment_title,
    oe.id AS episode_id, oe.episode_number,
    v.id AS video_id, v.title AS video_title,
    v.youtube_video_id, v.published_at
"""

# LEFT JOINs keep items whose segment or presenter is missing.
_ITEM_FROM = """
    FROM overtime_cool_not_cool_results r
    LEFT JOIN overtime_segments os ON os.id = r.segment_id
    LEFT JOIN overtime_episodes oe ON oe.id = os.episode_id
    LEFT JOIN videos v ON v.id = oe.video_id
    LEFT JOIN players p ON p.id = r.presenter_id
"""


def _all(sql, params=None):
    with engine.connect() as conn:
        rows = conn.execute(text(sql), params or {}).mappings().all()
    return [dict(row) for row in rows]


def get_overview():
    """Item count and a count for each verdict."""
    return _all("""
        SELECT
            COUNT(*) AS item_count,
            COUNT(*) FILTER (WHERE overall = 'super_cool') AS super_cool,
            COUNT(*) FILTER (WHERE overall = 'cool') AS cool,
            COUNT(*) FILTER (WHERE overall = 'tie') AS tie,
            COUNT(*) FILTER (WHERE overall = 'not_cool') AS not_cool,
            COUNT(*) FILTER (WHERE overall = 'super_not_cool') AS super_not_cool,
            COUNT(*) FILTER (WHERE overall IS NULL) AS no_verdict
        FROM overtime_cool_not_cool_results
    """)[0]


def list_items(
    q=None, presenter_id=None, voter_id=None, vote=None,
    overall=None, sort="newest", limit=50, offset=0,
):
    """Return (items, total).

    `vote` only applies together with `voter_id`. overall="none" finds items
    without a verdict.
    """
    where, params = [], {}

    if q:
        where.append("r.item_name ILIKE :q")
        params["q"] = f"%{q}%"
    if presenter_id is not None:
        where.append("r.presenter_id = :presenter_id")
        params["presenter_id"] = presenter_id
    if overall in VERDICTS:
        where.append("r.overall = :overall")
        params["overall"] = overall
    elif overall == "none":
        where.append("r.overall IS NULL")
    if voter_id is not None:
        vote_sql = ""
        if vote:
            vote_sql = "AND iv.vote::text = :vote"
            params["vote"] = vote
        where.append(f"""EXISTS (
            SELECT 1 FROM overtime_cool_not_cool_item_votes iv
            WHERE iv.item_id = r.item_id AND iv.voter_id = :voter_id {vote_sql}
        )""")
        params["voter_id"] = voter_id

    where_sql = "WHERE " + " AND ".join(where) if where else ""
    order_sql = SORTS.get(sort, SORTS["newest"])

    total = _all(f"SELECT COUNT(*) AS n {_ITEM_FROM} {where_sql}", params)[0]["n"]
    items = _all(
        f"""SELECT {_ITEM_COLUMNS} {_ITEM_FROM} {where_sql}
            ORDER BY {order_sql} LIMIT :limit OFFSET :offset""",
        {**params, "limit": limit, "offset": offset},
    )
    return items, total


def get_item(item_id: int):
    """One item with its votes and the other items from its segment, or None."""
    rows = _all(
        f"SELECT {_ITEM_COLUMNS} {_ITEM_FROM} WHERE r.item_id = :item_id",
        {"item_id": item_id},
    )
    if not rows:
        return None

    item = rows[0]
    item["votes"] = _all("""
        SELECT pl.id AS voter_id, pl.name AS voter_name, iv.vote::text AS vote
        FROM overtime_cool_not_cool_item_votes iv
        JOIN players pl ON pl.id = iv.voter_id
        WHERE iv.item_id = :item_id
        ORDER BY pl.name
    """, {"item_id": item_id})
    item["related"] = _all("""
        SELECT r.item_id, r.item_name, r.overall, p.name AS presenter_name
        FROM overtime_cool_not_cool_results r
        LEFT JOIN players p ON p.id = r.presenter_id
        WHERE r.segment_id = :segment_id AND r.item_id <> :item_id
        ORDER BY r.item_id
    """, {"segment_id": item["segment_id"], "item_id": item_id})
    return item


def get_segment_items(segment_id: int):
    """Items in the shape _cool_not_cool.html expects, using two queries."""
    items = _all("""
        SELECT r.item_id, r.item_name, r.overall, p.name AS presenter_name
        FROM overtime_cool_not_cool_results r
        LEFT JOIN players p ON p.id = r.presenter_id
        WHERE r.segment_id = :segment_id
        ORDER BY r.item_id
    """, {"segment_id": segment_id})
    votes = _all("""
        SELECT iv.item_id, pl.name AS voter_name, iv.vote::text AS vote
        FROM overtime_cool_not_cool_item_votes iv
        JOIN overtime_cool_not_cool_items i ON i.id = iv.item_id
        JOIN players pl ON pl.id = iv.voter_id
        WHERE i.segment_id = :segment_id
        ORDER BY pl.name
    """, {"segment_id": segment_id})

    by_item = {item["item_id"]: item for item in items}
    for item in items:
        item["votes"] = []
    for row in votes:
        by_item[row.pop("item_id")]["votes"].append(row)
    return items


def get_presenter_leaderboard(min_items=1):
    """cool_pct is cool votes as a share of cool plus not cool votes."""
    return _all("""
        SELECT
            p.id AS player_id, p.name AS player_name,
            COUNT(*) AS items_presented,
            COUNT(*) FILTER (WHERE r.overall = 'super_cool') AS super_cool_items,
            COUNT(*) FILTER (WHERE r.overall = 'super_not_cool') AS super_not_cool_items,
            ROUND(100.0 * SUM(r.cool_votes)
                / NULLIF(SUM(r.cool_votes + r.not_cool_votes), 0), 1) AS cool_pct
        FROM overtime_cool_not_cool_results r
        JOIN players p ON p.id = r.presenter_id
        GROUP BY p.id, p.name
        HAVING COUNT(*) >= :min_items
        ORDER BY cool_pct DESC NULLS LAST, items_presented DESC, p.name
    """, {"min_items": min_items})


def get_voter_leaderboard(min_votes=1):
    """lone_votes counts votes where at least three others all disagreed."""
    return _all("""
        SELECT
            p.id AS player_id, p.name AS player_name,
            COUNT(*) FILTER (WHERE iv.vote = 'cool') AS cool_votes,
            COUNT(*) FILTER (WHERE iv.vote = 'not_cool') AS not_cool_votes,
            ROUND(100.0 * COUNT(*) FILTER (WHERE iv.vote = 'cool')
                / NULLIF(COUNT(*) FILTER (WHERE iv.vote IN ('cool', 'not_cool')), 0), 1
            ) AS cool_pct,
            COUNT(*) FILTER (WHERE
                (iv.vote = 'cool' AND r.cool_votes = 1 AND r.not_cool_votes >= 3)
                OR (iv.vote = 'not_cool' AND r.not_cool_votes = 1 AND r.cool_votes >= 3)
            ) AS lone_votes
        FROM overtime_cool_not_cool_item_votes iv
        JOIN overtime_cool_not_cool_results r ON r.item_id = iv.item_id
        JOIN players p ON p.id = iv.voter_id
        GROUP BY p.id, p.name
        HAVING COUNT(*) >= :min_votes
        ORDER BY cool_pct DESC NULLS LAST, p.name
    """, {"min_votes": min_votes})


def get_voter_agreement(min_shared=1):
    """Agreement per pair, over items where both voted cool or not cool."""
    return _all("""
        SELECT
            p1.id AS voter_a_id, p1.name AS voter_a,
            p2.id AS voter_b_id, p2.name AS voter_b,
            COUNT(*) AS shared_votes,
            ROUND(100.0 * AVG((a.vote = b.vote)::int), 1) AS agree_pct
        FROM overtime_cool_not_cool_item_votes a
        JOIN overtime_cool_not_cool_item_votes b
            ON a.item_id = b.item_id AND a.voter_id < b.voter_id
        JOIN players p1 ON p1.id = a.voter_id
        JOIN players p2 ON p2.id = b.voter_id
        WHERE a.vote IN ('cool', 'not_cool') AND b.vote IN ('cool', 'not_cool')
        GROUP BY p1.id, p1.name, p2.id, p2.name
        HAVING COUNT(*) >= :min_shared
        ORDER BY agree_pct DESC, shared_votes DESC
    """, {"min_shared": min_shared})


def get_people():
    """Presenters and voters, for the filter dropdowns."""
    presenters = _all("""
        SELECT id, name FROM players p
        WHERE EXISTS (SELECT 1 FROM overtime_cool_not_cool_items i
                      WHERE i.presenter_id = p.id)
        ORDER BY name
    """)
    voters = _all("""
        SELECT id, name FROM players p
        WHERE EXISTS (SELECT 1 FROM overtime_cool_not_cool_item_votes iv
                      WHERE iv.voter_id = p.id)
        ORDER BY name
    """)
    return presenters, voters


def get_lone_vote_items(player_id: int):
    """Items where this voter stood alone against at least three others."""
    return _all(f"""
        SELECT {_ITEM_COLUMNS}, iv.vote::text AS player_vote
        {_ITEM_FROM}
        JOIN overtime_cool_not_cool_item_votes iv
            ON iv.item_id = r.item_id AND iv.voter_id = :player_id
        WHERE (iv.vote = 'cool' AND r.cool_votes = 1 AND r.not_cool_votes >= 3)
           OR (iv.vote = 'not_cool' AND r.not_cool_votes = 1 AND r.cool_votes >= 3)
        ORDER BY oe.episode_number DESC NULLS LAST, r.item_id
    """, {"player_id": player_id})


def get_player(player_id: int):
    """Everything for a player page, or None if they never took part."""
    presenter = next(
        (r for r in get_presenter_leaderboard() if r["player_id"] == player_id), None
    )
    voter = next(
        (r for r in get_voter_leaderboard() if r["player_id"] == player_id), None
    )
    if not presenter and not voter:
        return None

    agreement = []
    for row in get_voter_agreement():
        if player_id == row["voter_a_id"]:
            other_id, other = row["voter_b_id"], row["voter_b"]
        elif player_id == row["voter_b_id"]:
            other_id, other = row["voter_a_id"], row["voter_a"]
        else:
            continue
        agreement.append({
            "player_id": other_id,
            "player_name": other,
            "shared_votes": row["shared_votes"],
            "agree_pct": row["agree_pct"],
        })

    return {
        "id": player_id,
        "name": (presenter or voter)["player_name"],
        "presenter": presenter,
        "voter": voter,
        "agreement": agreement,
        "lone_items": get_lone_vote_items(player_id),
    }
