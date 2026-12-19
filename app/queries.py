from collections import defaultdict, Counter
from sqlalchemy import text
from app.db import engine

def resolve_battle_winner(
    winner_status: str,
    calculated_winner: str | None,
    stored_winner: str | None,
) -> str | None:
    """Resolve the displayed winner using the overall outcome."""

    stored_winner = (stored_winner or "").strip() or None

    if winner_status == "declared":
        return calculated_winner or stored_winner

    if winner_status == "tie":
        return stored_winner or calculated_winner

    return None


def get_battle_summary(video_id: int):
    """Return lightweight battle information for the video overview."""

    sql = text("""
        SELECT
            b.id,
            v.title,
            b.description,
            b.winner_status,
            b.winner AS stored_winner,

            (
                SELECT COUNT(DISTINCT bp.player_id)
                FROM battle_players bp
                WHERE bp.battle_id = b.id
            ) AS competitor_count,

            (
                SELECT COUNT(*)
                FROM battle_rounds br
                WHERE br.battle_id = b.id
            ) AS round_count,

            (
                SELECT STRING_AGG(
                    CASE
                        WHEN r.player_id IS NOT NULL THEN p.name
                        WHEN r.battle_team_id IS NOT NULL THEN
                            bt.name ||
                            CASE
                                WHEN members.names IS NOT NULL
                                THEN ' (' || members.names || ')'
                                ELSE ''
                            END
                    END,
                    ', ' ORDER BY COALESCE(p.name, bt.name)
                )
                FROM battle_results r
                LEFT JOIN players p
                    ON p.id = r.player_id
                LEFT JOIN battle_teams bt
                    ON bt.id = r.battle_team_id
                LEFT JOIN LATERAL (
                    SELECT STRING_AGG(
                        mp.name, ', ' ORDER BY mp.name
                    ) AS names
                    FROM v_battle_final_team_members btm
                    JOIN battle_players bp
                        ON bp.id = btm.battle_player_id
                    JOIN players mp
                        ON mp.id = bp.player_id
                    WHERE btm.team_id = r.battle_team_id
                ) members ON TRUE
                WHERE r.battle_id = b.id
                  AND r.placement = 1
            ) AS winner

        FROM battles b
        JOIN videos v
            ON v.id = b.video_id
        WHERE b.video_id = :video_id
    """)

    with engine.connect() as conn:
        row = conn.execute(
            sql,
            {"video_id": video_id}
        ).mappings().first()

        if not row:
            return None

        result = dict(row)

        result["winner"] = resolve_battle_winner(
            result["winner_status"],
            result["winner"],
            result.pop("stored_winner"),
        )

        return result


def get_battle_view(video_id: int):
    with engine.connect() as conn:

        # =========================
        # 1️⃣ Load battle + video
        # =========================
        battle_row = conn.execute(
            text("""
                SELECT
                    b.id AS battle_id,
                    b.description,
                    b.rules,
                    b.notes,
                    b.winner AS stored_winner,
                    b.winner_status,
                    v.id AS video_id,
                    v.title
                FROM battles b
                JOIN videos v
                    ON v.id = b.video_id
                WHERE v.id = :video_id
                LIMIT 1
            """),
            {"video_id": video_id}
        ).mappings().fetchone()

        if not battle_row:
            return None

        # =========================
        # 2️⃣ Teams / Players
        # =========================

        team_rows = conn.execute(
            text("""
                SELECT
                    id,
                    name,
                    accent_color
                FROM battle_teams
                WHERE battle_id = :battle_id
                ORDER BY id;
            """),
            {"battle_id": battle_row["battle_id"]}
        ).mappings().all()

        teams = []

        # -------------------------
        # Team battle
        # -------------------------
        if team_rows:

            for team in team_rows:

                members = conn.execute(
                    text("""
                        SELECT
                            p.id AS player_id,
                            p.name,
                            p.slug,
                            bp.is_guest,
                            bp.notes
                        FROM battle_team_members btm
                        JOIN battle_players bp
                            ON bp.id = btm.battle_player_id
                        JOIN players p
                            ON p.id = bp.player_id
                        WHERE btm.team_id = :team_id
                        ORDER BY p.name
                    """),
                    {"team_id": team["id"]}
                ).mappings().all()

                teams.append({
                    "name": team["name"],
                    "accent_color": team["accent_color"],
                    "players": [dict(x) for x in members]
                })

        # -------------------------
        # Individual battle
        # -------------------------
        else:

            players = conn.execute(
                text("""
                    SELECT
                        p.id AS player_id,
                        p.name,
                        p.slug,
                        bp.is_guest,
                        bp.accent_color,
                        bp.notes
                    FROM battle_players bp
                    JOIN players p
                        ON p.id = bp.player_id
                    WHERE bp.battle_id = :battle_id
                    ORDER BY p.name
                """),
                {"battle_id": battle_row["battle_id"]}
            ).mappings().all()

            teams = [{
                "name": "Players",
                "players": [dict(x) for x in players]
            }]

        # =========================
        # 3️⃣ Rounds
        # =========================

        rounds = conn.execute(
            text("""
                SELECT
                    br.id,
                    br.round_order,
                    br.name,
                    br.description,
                    br.rules,
                    br.score_label,
                    br.round_type
                FROM battle_rounds br
                WHERE br.battle_id = :battle_id
                ORDER BY br.round_order
            """),
            {"battle_id": battle_row["battle_id"]}
        ).mappings().all()

        timeline = []

        # Cumulative mini-game battles.
        cumulative_battle_ids = {109, 114, 120}
        previous_scores = {}

        for r in rounds:

            cumulative_scoring = (
                battle_row["battle_id"] in cumulative_battle_ids
                and (r["score_label"] or "").lower() in ("star", "stars")
            )

            # =====================
            # Overall round results
            # =====================

            results = conn.execute(
                text("""
                    SELECT
                        brp.id AS participant_id,
                        bp.id AS battle_player_id,
                        p.id AS player_id,
                        p.slug AS player_slug,
                        bt.id AS team_id,
                        COALESCE(p.name, bt.name) AS name,
                        COALESCE(bp.accent_color, bt.accent_color) AS accent_color,
                        brp.status,
                        brp.placement,
                        brp.score,
                        brp.notes,
                        brp.reward
                    FROM battle_round_participants brp
                    LEFT JOIN battle_players bp
                        ON brp.battle_player_id = bp.id
                    LEFT JOIN players p
                        ON p.id = bp.player_id
                    LEFT JOIN battle_teams bt
                        ON bt.id = brp.battle_team_id
                    WHERE brp.battle_round_id = :round_id
                    ORDER BY
                        brp.placement NULLS LAST,
                        COALESCE(p.name, bt.name)
                """),
                {"round_id": r["id"]}
            ).mappings().all()

            member_rows = conn.execute(
                text("""
                    SELECT
                        m.battle_round_participant_id AS participant_id,
                        bp.id AS battle_player_id,
                        p.id AS player_id,
                        p.name,
                        p.slug,
                        bp.is_guest
                    FROM v_battle_round_team_members m
                    JOIN battle_players bp
                        ON bp.id = m.battle_player_id
                    JOIN players p
                        ON p.id = bp.player_id
                    WHERE m.battle_round_id = :round_id
                    ORDER BY p.name
                """),
                {"round_id": r["id"]}
            ).mappings().all()

            members_by_participant = defaultdict(list)

            for member in member_rows:
                members_by_participant[
                    member["participant_id"]
                ].append(dict(member))

            stat_rows = conn.execute(
                text("""
                    SELECT
                        brps.battle_round_participant_id AS participant_id,
                        brps.battle_player_id,
                        p.name AS player_name,
                        p.slug AS player_slug,
                        brps.stat_key,
                        brps.stat_label,
                        brps.stat_value,
                        brps.display_order
                    FROM battle_round_participant_stats brps
                    LEFT JOIN battle_players bp
                        ON bp.id = brps.battle_player_id
                    LEFT JOIN players p
                        ON p.id = bp.player_id
                    JOIN battle_round_participants brp
                        ON brp.id = brps.battle_round_participant_id
                    WHERE brp.battle_round_id = :round_id
                    ORDER BY
                        brps.battle_round_participant_id,
                        p.name,
                        brps.display_order,
                        brps.id
                """),
                {"round_id": r["id"]}
            ).mappings().all()

            stats_by_participant = defaultdict(lambda: {
                "players": {},
                "stats": []
            })

            for stat in stat_rows:
                participant = stats_by_participant[stat["participant_id"]]

                if stat["battle_player_id"] is not None:
                    player = participant["players"].setdefault(
                        stat["battle_player_id"],
                        {
                            "battle_player_id": stat["battle_player_id"],
                            "name": stat["player_name"],
                            "slug": stat["player_slug"],
                            "stats": []
                        }
                    )

                    player["stats"].append({
                        "key": stat["stat_key"],
                        "label": stat["stat_label"],
                        "value": stat["stat_value"],
                        "display_order": stat["display_order"]
                    })

                else:
                    participant["stats"].append({
                        "key": stat["stat_key"],
                        "label": stat["stat_label"],
                        "value": stat["stat_value"],
                        "display_order": stat["display_order"]
                    })

            # =====================
            # Matches
            # =====================

            matches = []

            match_rows = conn.execute(
                text("""
                    SELECT
                        id,
                        match_order,
                        title
                    FROM battle_round_matches
                    WHERE battle_round_id = :round_id
                    ORDER BY match_order
                """),
                {"round_id": r["id"]}
            ).mappings().all()

            for match in match_rows:
                participants = conn.execute(
                    text("""
                        SELECT
                            p.id AS player_id,
                            p.slug AS player_slug,
                            bt.id AS team_id,
                            COALESCE(p.name, bt.name) AS name,
                            brmp.placement,
                            brmp.score,
                            brmp.status,
                            brmp.notes
                        FROM battle_round_match_participants brmp

                        LEFT JOIN battle_players bp
                            ON bp.id = brmp.battle_player_id

                        LEFT JOIN players p
                            ON p.id = bp.player_id

                        LEFT JOIN battle_teams bt
                            ON bt.id = brmp.battle_team_id

                        WHERE brmp.battle_round_match_id = :match_id

                        ORDER BY
                            brmp.placement NULLS LAST,
                            COALESCE(p.name, bt.name)
                    """),
                    {"match_id": match["id"]}
                ).mappings().all()

                matches.append({
                    "id": match["id"],
                    "match_order": match["match_order"],
                    "title": match["title"],
                    "participants": [
                        dict(x) for x in participants
                    ]
                })

            # =====================
            # Add round to timeline
            # =====================

            elimination_rows = conn.execute(
                text("""
                    SELECT
                        bre.elimination_order,
                        bp.id AS battle_player_id,
                        p.id AS player_id,
                        p.slug AS player_slug,
                        bt.id AS team_id,
                        COALESCE(p.name, bt.name) AS name,
                        bre.notes
                    FROM battle_round_eliminations bre
                    LEFT JOIN battle_players bp
                        ON bp.id = bre.battle_player_id
                    LEFT JOIN players p
                        ON p.id = bp.player_id
                    LEFT JOIN battle_teams bt
                        ON bt.id = bre.battle_team_id
                    WHERE bre.battle_round_id = :round_id
                    ORDER BY bre.elimination_order
                """),
                {"round_id": r["id"]}
            ).mappings().all()

            round_results = []

            for result in results:
                item = dict(result)

                item["members"] = members_by_participant.get(
                    result["participant_id"], []
                )

                detail = stats_by_participant.get(result["participant_id"])

                if detail:
                    item["stats"] = detail["stats"]
                    item["players"] = list(detail["players"].values())
                else:
                    item["stats"] = []
                    item["players"] = []

                item["score_delta"] = None

                if cumulative_scoring and item["score"] is not None:
                    if item["battle_player_id"] is not None:
                        participant_key = (
                            "player", item["battle_player_id"]
                        )
                    else:
                        participant_key = (
                            "team", item["team_id"]
                        )

                    previous_score = previous_scores.get(
                        participant_key, 0
                    )

                    item["score_delta"] = (
                        item["score"] - previous_score
                    )

                    previous_scores[participant_key] = item["score"]

                round_results.append(item)

            timeline.append({
                "id": r["id"],
                "round_order": r["round_order"],
                "name": r["name"],
                "description": r["description"],
                "rules": r["rules"],
                "round_type": r["round_type"],
                "score_label": r["score_label"],
                "cumulative_scoring": cumulative_scoring,
                "results": round_results,
                "eliminations": [dict(x) for x in elimination_rows],
                "matches": matches
            })

        # =========================
        # 4️⃣ Final standings
        # =========================

        final_standings = conn.execute(
            text("""
                SELECT
                    br.player_id,
                    br.battle_team_id,
                    COALESCE(p.name, bt.name) AS name,
                    br.status,
                    br.placement,
                    br.score,
                    br.notes
                FROM battle_results br
                LEFT JOIN players p
                    ON p.id = br.player_id
                LEFT JOIN battle_teams bt
                    ON bt.id = br.battle_team_id
                WHERE br.battle_id = :battle_id
                ORDER BY
                    br.placement NULLS LAST,
                    COALESCE(p.name, bt.name)
            """),
            {"battle_id": battle_row["battle_id"]}
        ).mappings().all()

        winner_parts = []

        for result in final_standings:

            if result["placement"] != 1:
                continue

            # Individual winner
            if result["player_id"] is not None:
                winner_parts.append(result["name"])

            # Team winner
            elif result["battle_team_id"] is not None:

                members = conn.execute(
                    text("""
                        SELECT p.name
                        FROM v_battle_final_team_members btm
                        JOIN battle_players bp
                            ON bp.id = btm.battle_player_id
                        JOIN players p
                            ON p.id = bp.player_id
                        WHERE btm.team_id = :team_id
                        ORDER BY p.name
                    """),
                    {"team_id": result["battle_team_id"]}
                ).scalars().all()

                team_name = result["name"]

                if members:
                    team_name += f" ({', '.join(members)})"

                winner_parts.append(team_name)

        calculated_winner = (
            ", ".join(winner_parts) if winner_parts else None
        )

        winner = resolve_battle_winner(
            battle_row["winner_status"],
            calculated_winner,
            battle_row["stored_winner"],
        )

    # =========================
    # 5️⃣ Shape data for template
    # =========================

    return {
        "id": battle_row["battle_id"],
        "title": battle_row["title"],
        "winner": winner,
        "winner_status": battle_row["winner_status"],
        "format": "standard",
        "description": battle_row["description"],
        "rules": battle_row["rules"],
        "notes": battle_row["notes"],
        "teams": teams,
        "timeline": timeline,
        "final_standings": [dict(x) for x in final_standings]
    }

def get_battles():
    sql = text("""
        SELECT
            b.id AS battle_id,
            b.winner_status,
            b.video_id,
            b.winner,
            b.description,
            v.title,
            v.published_at,
            v.youtube_video_id
        FROM battles b
        JOIN videos v
          ON v.id = b.video_id
        ORDER BY v.published_at DESC, b.id DESC
    """)

    with engine.connect() as conn:
        return [
            dict(row)
            for row in conn.execute(sql).mappings()
        ]

def get_battle_video_id(battle_id: int):
    sql = text("""
        SELECT video_id
        FROM battles
        WHERE id = :battle_id
    """)

    with engine.connect() as conn:
        return conn.execute(
            sql,
            {"battle_id": battle_id},
        ).scalar_one_or_none()

def get_overtime_summary(video_id: int):
    """Return lightweight Overtime information for the video overview."""
    sql = text("""
        SELECT
            oe.id AS episode_id,
            oe.episode_number,
            os.id AS segment_id,
            os.segment_order,
            os.title,
            os.notes,
            st.name AS segment_type,
            st.canonical_name
        FROM overtime_episodes oe
        JOIN overtime_segments os
            ON os.episode_id = oe.id
        JOIN overtime_segment_types st
            ON st.id = os.segment_type_id
        WHERE oe.video_id = :video_id
        ORDER BY os.segment_order NULLS LAST, os.id
    """)

    with engine.connect() as conn:
        rows = conn.execute(
            sql,
            {"video_id": video_id},
        ).mappings().all()

    if not rows:
        return None

    segments = []

    for row in rows:
        display_name = row["segment_type"]

        if display_name == "Misc Segment":
            display_name = (
                row["title"]
                or row["notes"]
                or display_name
            )

        segments.append({
            "segment_id": row["segment_id"],
            "segment_order": row["segment_order"],
            "segment_type": row["segment_type"],
            "canonical_name": (
                row["canonical_name"] or row["segment_type"]
            ),
            "display_name": display_name,
            "title": row["title"],
        })

    return {
        "id": rows[0]["episode_id"],
        "episode_number": rows[0]["episode_number"],
        "segment_count": len(segments),
        "segments": segments,
    }


def get_overtime_view(video_id: int):
    with engine.connect() as conn:

        # 1️⃣ Find episode
        episode = conn.execute(
            text("""
                SELECT id
                FROM overtime_episodes
                WHERE video_id = :video_id
                LIMIT 1
            """),
            {"video_id": video_id}
        ).mappings().first()

        if not episode:
            return None

        # 2️⃣ Get segments for this episode
        segments = conn.execute(
            text("""
                SELECT
                    os.id,
                    os.title,
                    os.notes,
                    st.name,
                    st.canonical_name
                FROM overtime_segments os
                JOIN overtime_segment_types st
                ON st.id = os.segment_type_id
                WHERE os.episode_id = :episode_id
                ORDER BY os.segment_order NULLS LAST, os.id
            """),
            {"episode_id": episode["id"]}
        ).mappings().all()

        if not segments:
            return None

        formatted_segments = []

        for segment in segments:

            segment_id = segment["id"]
            raw_type = segment["name"]
            canonical_type = segment["canonical_name"] or raw_type

            # =========================
            # 🎬 COOL NOT COOL
            # =========================
            if canonical_type in ("Cool Not Cool", "Not Cool Cool"):

                items = conn.execute(
                    text("""
                        SELECT
                            i.id,
                            i.item_name,
                            p.name AS presenter_name
                        FROM overtime_cool_not_cool_items i
                        LEFT JOIN players p
                          ON p.id = i.presenter_id
                        WHERE i.segment_id = :segment_id
                        ORDER BY i.id
                    """),
                    {"segment_id": segment_id}
                ).mappings().all()

                formatted_items = []

                for item in items:
                    votes = conn.execute(
                        text("""
                            SELECT
                                pl.name AS voter_name,
                                v.vote
                            FROM overtime_cool_not_cool_item_votes v
                            JOIN players pl
                              ON pl.id = v.voter_id
                            WHERE v.item_id = :item_id
                            ORDER BY pl.name
                        """),
                        {"item_id": item["id"]}
                    ).mappings().all()

                    vote_values = [v["vote"] for v in votes]
                    cool_count = vote_values.count("cool")
                    not_cool_count = vote_values.count("not_cool")
                    total_votes = len(vote_values)

                    overall = None

                    if total_votes > 0 and cool_count == total_votes:
                        overall = "super_cool"
                    elif total_votes > 0 and not_cool_count == total_votes:
                        overall = "super_not_cool"
                    elif cool_count > not_cool_count:
                        overall = "cool"
                    elif not_cool_count > cool_count:
                        overall = "not_cool"
                    elif cool_count == not_cool_count:
                        overall = "tie"


                    formatted_items.append({
                        "item_name": item["item_name"],
                        "presenter_name": item["presenter_name"],
                        "votes": [dict(v) for v in votes],
                        "overall": overall
                    })

                formatted_segments.append({
                    "segment_id": segment_id,
                    "segment_type": canonical_type,
                    "display_name": raw_type,
                    "items": formatted_items
                })


            # =========================
            # 🎡 WHEEL SEGMENT
            # =========================
            elif canonical_type in ("Wheel Unfortunate", "Wheel Fortunate"):

                events = conn.execute(
                    text("""
                        SELECT
                            w.id,
                            sp.name  AS selected_player,
                            sc.name  AS selected_character,
                            hp.name  AS host_name,
                            w.mechanism,
                            w.outcome_type,
                            w.outcome_text,
                            w.notes,
                            COALESCE(h.hosts, '[]'::json) AS hosts
                        FROM overtime_wheel_events w
                        LEFT JOIN players sp
                            ON sp.id = w.selected_player_id
                        LEFT JOIN player_characters sc
                            ON sc.id = w.selected_character_id
                        LEFT JOIN players hp
                            ON hp.id = w.host_id
                        LEFT JOIN LATERAL (
                            SELECT json_agg(
                                       json_build_object(
                                           'player', hpl.name,
                                           'character', hc.name,
                                           'verified', wh.verified
                                       ) ORDER BY wh.id
                                   ) AS hosts
                            FROM overtime_wheel_hosts wh
                            LEFT JOIN players hpl
                                ON hpl.id = wh.player_id
                            LEFT JOIN player_characters hc
                                ON hc.id = wh.character_id
                            WHERE wh.wheel_event_id = w.id
                        ) h ON true
                        WHERE w.segment_id = :segment_id
                        ORDER BY w.id
                    """),
                    {"segment_id": segment_id}
                ).mappings().all()

                formatted_segments.append({
                    "segment_id": segment_id,
                    "segment_type": raw_type,
                    "events": [dict(e) for e in events]
                })

            # =========================
            # 🎯 BETCHA
            # =========================
            elif canonical_type == "Betcha":

                event = conn.execute(
                    text("""
                        SELECT
                            p.name AS presenter_name,
                            b.bet_description,
                            b.outcome
                        FROM overtime_betcha_events b
                        JOIN players p
                        ON p.id = b.presenter_id
                        WHERE b.segment_id = :segment_id
                    """),
                    {"segment_id": segment_id}
                ).mappings().first()

                votes = conn.execute(
                    text("""
                        SELECT
                            pl.name AS voter_name,
                            v.vote
                        FROM overtime_betcha_votes v
                        JOIN players pl
                          ON pl.id = v.voter_id
                        WHERE v.segment_id = :segment_id
                        ORDER BY pl.name
                    """),
                    {"segment_id": segment_id}
                ).mappings().all()

                formatted_segments.append({
                    "segment_id": segment_id,
                    "segment_type": raw_type,
                    "event": dict(event) if event else None,
                    "votes": [dict(v) for v in votes]
                })

            # =========================
            # 🎨 GET CRAFTY
            # =========================
            elif canonical_type == "Get Crafty":

                event = conn.execute(
                    text("""
                        SELECT
                            challenge_name,
                            description,
                            winner_id,
                            notes
                        FROM overtime_get_crafty_events
                        WHERE segment_id = :segment_id
                    """),
                    {"segment_id": segment_id}
                ).mappings().first()

                participants = conn.execute(
                    text("""
                        SELECT
                            p.name AS player_name,
                            gp.placement,
                            gp.notes
                        FROM overtime_get_crafty_participants gp
                        JOIN players p
                            ON p.id = gp.player_id
                        JOIN overtime_get_crafty_events ge
                            ON ge.id = gp.event_id
                        WHERE ge.segment_id = :segment_id
                        ORDER BY
                            gp.placement NULLS LAST,
                            p.name
                    """),
                    {"segment_id": segment_id}
                ).mappings().all()

                formatted_segments.append({
                    "segment_id": segment_id,
                    "segment_type": raw_type,
                    "event": dict(event) if event else None,
                    "participants": [dict(p) for p in participants]
                })

            # =========================
            # 🕵️ I SPY TY
            # =========================
            elif canonical_type == "I Spy Ty":

                event = conn.execute(
                    text("""
                        SELECT
                            e.id,
                            e.location,
                            e.disguise,
                            pc.name AS character_name,
                            e.reward,
                            e.notes
                        FROM overtime_i_spy_ty_events e
                        LEFT JOIN player_characters pc
                            ON pc.id = e.character_id
                        WHERE e.segment_id = :segment_id
                    """),
                    {"segment_id": segment_id}
                ).mappings().first()

                participants = []

                if event:
                    participants = conn.execute(
                        text("""
                            SELECT
                                p.name AS player_name,
                                ip.role,
                                ip.found_ty,
                                ip.find_order,
                                ip.received_reward,
                                ip.notes
                            FROM overtime_i_spy_ty_participants ip
                            JOIN players p
                                ON p.id = ip.player_id
                            WHERE ip.event_id = :event_id
                            ORDER BY
                                (ip.role = 'hider') DESC,
                                ip.find_order NULLS LAST,
                                ip.found_ty DESC NULLS LAST,
                                p.name
                        """),
                        {"event_id": event["id"]}
                    ).mappings().all()

                formatted_segments.append({
                    "segment_id": segment_id,
                    "segment_type": raw_type,
                    "event": dict(event) if event else None,
                    "participants": [dict(p) for p in participants]
                })

            # =========================
            # 🎮 DEFAULT / PARTICIPANT SEGMENTS
            # =========================
            elif canonical_type == "Game Time":
                event = conn.execute(
                    text("""
                        SELECT
                            e.id,
                            e.game_description,
                            e.score_label,
                            e.win_condition,
                            p.name AS winner_name
                        FROM overtime_game_time_events e
                        LEFT JOIN players p
                        ON p.id = e.winner_player_id
                        WHERE e.segment_id = :segment_id
                        LIMIT 1
                    """),
                    {"segment_id": segment_id}
                ).mappings().first()


                results = []

                if event is not None:
                    results = conn.execute(
                        text("""
                            SELECT
                                p.name,
                                r.score_display,
                                r.is_winner
                            FROM overtime_game_time_results r
                            JOIN players p ON p.id = r.player_id
                            WHERE r.event_id = :event_id
                            ORDER BY r.score_numeric DESC NULLS LAST
                        """),
                        {"event_id": event["id"]}
                    ).mappings().all()

                formatted_segments.append({
                    "segment_id": segment_id,
                    "segment_type": raw_type,
                    "event": dict(event) if event else None,
                    "results": [dict(r) for r in results]
                })
            elif canonical_type == "Absurd Recurds":
                record = conn.execute(
                    text("""
                        SELECT
                            ar.record_description,
                            p.name AS player_name,
                            ar.outcome,
                            ar.notes
                        FROM overtime_absurd_recurds ar
                        LEFT JOIN players p
                        ON p.id = ar.player_id
                        WHERE ar.segment_id = :segment_id
                        LIMIT 1
                    """),
                    {"segment_id": segment_id}
                ).mappings().first()

                formatted_segments.append({
                    "segment_id": segment_id,
                    "segment_type": raw_type,
                    "record": dict(record) if record else None
                })
                            
            elif canonical_type == "Judge Dudy":

                case = conn.execute(
                    text("""
                        SELECT
                            c.id,
                            c.case_title,
                            c.case_description,
                            c.verdict
                        FROM overtime_judge_dudy_cases c
                        WHERE c.segment_id = :segment_id
                        LIMIT 1
                    """),
                    {"segment_id": segment_id}
                ).mappings().first()

                participants = []

                if case:
                    participants = conn.execute(
                        text("""
                            SELECT
                                p.name,
                                j.role
                            FROM overtime_judge_dudy_participants j
                            JOIN players p
                              ON p.id = j.player_id
                            WHERE j.case_id = :case_id
                        """),
                        {"case_id": case["id"]}
                    ).mappings().all()

                # Convert participants into role dictionary
                
                role_map = defaultdict(list)

                for p in participants:
                    role_map[p["role"]].append(p["name"])

                role_map = dict(role_map)

                
                formatted_segments.append({
                    "segment_id": segment_id,
                    "segment_type": raw_type,
                    "case": {
                        "title": case["case_title"] if case else None,
                        "description": case["case_description"] if case else None,
                        "verdict": case["verdict"] if case else None,
                        "participants": role_map
                    } if case else None
                })
            elif canonical_type in ("Top 10", "Not Top 10", "Top 15"):
                event = conn.execute(
                    text("""
                        SELECT
                            tle.id,
                            tle.title,
                            p.name AS presenter_name
                        FROM overtime_top_list_events tle
                        LEFT JOIN players p
                            ON p.id = tle.presenter_id
                        WHERE tle.segment_id = :segment_id
                    """),
                    {"segment_id": segment_id}
                ).mappings().first()

                entries = []

                if event:
                    entries = conn.execute(
                        text("""
                            SELECT
                                i.id,
                                i.rank,
                                i.rank_display,
                                i.item_text,
                                i.item_type,
                                i.reveal_order,
                                m.media_type,
                                m.media_url,
                                m.alt_text
                            FROM overtime_top_list_items i
                            LEFT JOIN overtime_top_list_item_media m
                                ON m.item_id = i.id
                            WHERE i.event_id = :event_id
                            ORDER BY
                                CASE
                                    WHEN i.item_type = 'ranked' THEN 0
                                    ELSE 1
                                END,
                                i.rank DESC,
                                i.reveal_order ASC NULLS LAST;
                        """),
                        {"event_id": event["id"]}
                    ).mappings().all()

                formatted_segments.append({
                    "segment_id": segment_id,
                    "segment_type": raw_type,
                    "event": dict(event) if event else None,
                    "entries": [
                        dict(e) for e in entries
                        if e["item_type"] == "ranked"
                    ],
                    "honorable_mentions": [
                        dict(e) for e in entries
                        if e["item_type"] == "honorable_mention"
                    ]
                })
            elif canonical_type == "Taste Test":

                event = conn.execute(
                    text("""
                        SELECT
                            e.id,
                            e.food_item,
                            p.name AS participant_name
                        FROM overtime_taste_test_events e
                        LEFT JOIN players p
                            ON p.id = e.participant_id
                        WHERE e.segment_id = :segment_id
                    """),
                    {"segment_id": segment_id}
                ).mappings().first()
                samples = []
                rankings = []

                if event:

                    samples = conn.execute(
                        text("""
                            SELECT
                                sample_label,
                                actual_item,
                                guessed_item,
                                LOWER(actual_item) = LOWER(guessed_item) AS guess_correct
                            FROM overtime_taste_test_samples
                            WHERE event_id = :event_id
                            ORDER BY sample_label
                        """),
                        {"event_id": event["id"]}
                    ).mappings().all()

                    rankings = conn.execute(
                        text("""
                            SELECT
                                r.placement,
                                s.sample_label,
                                s.actual_item,
                                s.guessed_item,
                                LOWER(s.actual_item) = LOWER(s.guessed_item) AS guess_correct
                            FROM overtime_taste_test_rankings r
                            JOIN overtime_taste_test_samples s
                                ON s.id = r.sample_id
                            WHERE s.event_id = :event_id
                            ORDER BY r.placement
                        """),
                        {"event_id": event["id"]}
                    ).mappings().all()
                formatted_segments.append({
                    "segment_id": segment_id,
                    "segment_type": raw_type,
                    "event": dict(event) if event else None,
                    "rankings": [dict(r) for r in rankings],
                    "samples": [dict(s) for s in samples]
                })
            elif canonical_type == "Wives vs Chad":
                event = conn.execute(
                    text("""
                        SELECT
                            id,
                            theme,
                            winner,
                            notes
                        FROM overtime_wives_vs_chad_events
                        WHERE segment_id = :segment_id
                        LIMIT 1
                    """),
                    {"segment_id": segment_id}
                ).mappings().first()

                questions = []

                if event:
                    questions = conn.execute(
                        text("""
                            SELECT
                                question_order,
                                round_name,
                                question_text,
                                wives_answer,
                                chad_answer,
                                correct_answer,
                                wives_correct,
                                chad_correct,
                                notes
                            FROM overtime_wives_vs_chad_questions
                            WHERE event_id = :event_id
                            ORDER BY question_order
                        """),
                        {"event_id": event["id"]}
                    ).mappings().all()

                formatted_segments.append({
                    "segment_id": segment_id,
                    "segment_type": raw_type,
                    "event": dict(event) if event else None,
                    "questions": [dict(q) for q in questions]
                })
            elif canonical_type == "Culture Clash":
                event = conn.execute(
                    text("""
                        SELECT
                            e.id,

                            c1.name AS team_a_country,
                            c1.flag_emoji AS team_a_flag,

                            c2.name AS team_b_country,
                            c2.flag_emoji AS team_b_flag,

                            e.notes
                        FROM overtime_culture_clash_events e
                        LEFT JOIN countries c1
                            ON c1.id = e.team_a_country_id
                        LEFT JOIN countries c2
                            ON c2.id = e.team_b_country_id
                        WHERE e.segment_id = :segment_id
                        LIMIT 1
                    """),
                    {
                        "segment_id": segment["id"]
                    }
                ).mappings().first()
                #print(event)
                if event:

                    item_rows = conn.execute(
                        text("""
                            SELECT
                                i.id,
                                i.item_order,
                                i.food_name,
                                i.correct_name,

                                c.name AS country_name,
                                c.flag_emoji,

                                i.points,
                                i.notes
                            FROM overtime_culture_clash_items i
                            JOIN countries c
                                ON c.id = i.country_id
                            WHERE i.event_id = :event_id
                            ORDER BY i.item_order
                        """),
                        {
                            "event_id": event["id"]
                        }
                    ).mappings().all()

                    culture_clash_items = []

                    for item in item_rows:

                        guess_rows = conn.execute(
                            text("""
                                SELECT
                                    p.name AS player_name,
                                    g.guess_text,
                                    g.is_correct,
                                    g.notes
                                FROM overtime_culture_clash_guesses g
                                JOIN players p
                                    ON p.id = g.player_id
                                WHERE g.item_id = :item_id
                                ORDER BY p.name
                            """),
                            {
                                "item_id": item["id"]
                            }
                        ).mappings().all()

                        culture_clash_items.append({
                            "item_order": item["item_order"],
                            "food_name": item["food_name"],
                            "correct_name": item["correct_name"],
                            "country_name": item["country_name"],
                            "flag_emoji": item["flag_emoji"],
                            "guesses": [
                                dict(g)
                                for g in guess_rows
                            ]
                        })

                    formatted_segments.append({
                        "segment_id": segment_id,
                        "segment_type": raw_type,
                        "event": {
                            "team_a_country": event["team_a_country"],
                            "team_a_flag": event["team_a_flag"],

                            "team_b_country": event["team_b_country"],
                            "team_b_flag": event["team_b_flag"],

                            "notes": event["notes"]
                        },
                        "items": culture_clash_items
                    })
            elif canonical_type == "Commercial Clash":
                event = conn.execute(
                    text("""
                        SELECT
                            id,
                            sponsor_name,
                            notes
                        FROM overtime_commercial_clash_events
                        WHERE segment_id = :segment_id
                        LIMIT 1
                    """),
                    {"segment_id": segment_id}
                ).mappings().first()

                teams = []
                requirements = []

                if event:

                    # Challenge requirements
                    requirements = conn.execute(
                        text("""
                            SELECT
                                requirement_order,
                                requirement_text
                            FROM overtime_commercial_clash_requirements
                            WHERE event_id = :event_id
                            ORDER BY requirement_order
                        """),
                        {"event_id": event["id"]}
                    ).mappings().all()

                    # Teams
                    team_rows = conn.execute(
                        text("""
                            SELECT
                                id,
                                team_number,
                                commercial_theme,
                                commercial_title,
                                commercial_summary,
                                is_winner,
                                notes
                            FROM overtime_commercial_clash_teams
                            WHERE event_id = :event_id
                            ORDER BY team_number
                        """),
                        {"event_id": event["id"]}
                    ).mappings().all()

                    for team in team_rows:

                        members = conn.execute(
                            text("""
                                SELECT
                                    p.name AS player_name
                                FROM overtime_commercial_clash_team_members tm
                                JOIN players p
                                    ON p.id = tm.player_id
                                WHERE tm.team_id = :team_id
                                ORDER BY p.name
                            """),
                            {"team_id": team["id"]}
                        ).mappings().all()

                        teams.append({
                            "team_number": team["team_number"],
                            "commercial_theme": team["commercial_theme"],
                            "commercial_title": team["commercial_title"],
                            "commercial_summary": team["commercial_summary"],
                            "is_winner": team["is_winner"],
                            "notes": team["notes"],
                            "members": [dict(m) for m in members]
                        })
                formatted_segments.append({
                    "segment_id": segment_id,
                    "segment_type": raw_type,
                    "event": {
                        "sponsor_name": event["sponsor_name"],
                        "notes": event["notes"]
                    } if event else None,
                    "requirements": [dict(r) for r in requirements],
                    "teams": teams
                })
            elif canonical_type == "Fight Scene":
                fight_scene = conn.execute(
                    text("""
                        SELECT
                            theme,
                            participants,
                            notes
                        FROM overtime_fight_scenes
                        WHERE segment_id = :segment_id
                        LIMIT 1
                    """),
                    {"segment_id": segment_id}
                ).mappings().first()

                formatted_segments.append({
                    "segment_id": segment_id,
                    "segment_type": raw_type,
                    "fight_scene": dict(fight_scene) if fight_scene else None
                })
            elif canonical_type == "50-50":
                fifty_fifty = conn.execute(
                    text("""
                        SELECT
                            e.id,
                            e.winner_player_id,
                            p.name AS winner_name,
                            e.notes
                        FROM overtime_50_50_events e
                        LEFT JOIN players p
                            ON p.id = e.winner_player_id
                        WHERE e.segment_id = :segment_id
                        LIMIT 1
                    """),
                    {"segment_id": segment_id}
                ).mappings().first()

                if fifty_fifty:
                    challenges = conn.execute(
                        text("""
                            SELECT
                                id,
                                challenge_order,
                                round_number,
                                name,
                                notes
                            FROM overtime_50_50_challenges
                            WHERE event_id = :event_id
                            ORDER BY challenge_order
                        """),
                        {"event_id": fifty_fifty["id"]}
                    ).mappings().all()

                    formatted_challenges = []

                    for challenge in challenges:
                        attempts = conn.execute(
                            text("""
                                SELECT
                                    a.attempt_order,
                                    a.option_1,
                                    a.option_2,
                                    a.choice,
                                    a.outcome,
                                    a.result,
                                    a.notes,
                                    p.id AS player_id,
                                    p.name AS player_name,
                                    p.slug AS player_slug
                                FROM overtime_50_50_attempts a
                                JOIN players p
                                    ON p.id = a.player_id
                                WHERE a.challenge_id = :challenge_id
                                ORDER BY a.attempt_order
                            """),
                            {"challenge_id": challenge["id"]}
                        ).mappings().all()

                        formatted_challenges.append({
                            "id": challenge["id"],
                            "challenge_order": challenge["challenge_order"],
                            "round_number": challenge["round_number"],
                            "name": challenge["name"],
                            "notes": challenge["notes"],
                            "attempts": [
                                {
                                    "attempt_order": attempt["attempt_order"],
                                    "option_1": attempt["option_1"],
                                    "option_2": attempt["option_2"],
                                    "choice": attempt["choice"],
                                    "outcome": attempt["outcome"],
                                    "result": attempt["result"],
                                    "notes": attempt["notes"],
                                    "player": {
                                        "id": attempt["player_id"],
                                        "name": attempt["player_name"],
                                        "slug": attempt["player_slug"],
                                    },
                                }
                                for attempt in attempts
                            ],
                        })

                    formatted_segments.append({
                        "segment_id": segment_id,
                        "segment_type": raw_type,
                        "fifty_fifty": {
                            "winner": (
                                {
                                    "id": fifty_fifty["winner_player_id"],
                                    "name": fifty_fifty["winner_name"],
                                }
                                if fifty_fifty["winner_player_id"] is not None
                                else None
                            ),
                            "notes": fifty_fifty["notes"],
                            "challenges": formatted_challenges,
                        },
                    })
                else:
                    formatted_segments.append({
                        "segment_id": segment_id,
                        "segment_type": raw_type,
                        "fifty_fifty": None,
                    })
            else:
                formatted_segments.append({
                    "segment_id": segment_id,
                    "segment_type": raw_type,
                    "title": segment["title"],
                    "notes": segment["notes"],
                    "data": None
                })


        return {
            "segments": formatted_segments
        }


def get_bucket_list_summary(video_id: int):
    """Return lightweight Bucket List information for the video overview."""
    sql = text("""
        SELECT
            e.id,
            e.episode_number,
            e.location,
            COUNT(t.id) AS task_count
        FROM bucket_list_episodes e
        LEFT JOIN bucket_list_tasks t
            ON t.episode_id = e.id
        WHERE e.video_id = :video_id
        GROUP BY
            e.id,
            e.episode_number,
            e.location
    """)

    with engine.connect() as conn:
        row = conn.execute(
            sql,
            {"video_id": video_id},
        ).mappings().first()

    return dict(row) if row else None


def get_bucket_list_view(video_id: int):
    with engine.connect() as conn:

        # 1️⃣ Find episode
        episode = conn.execute(
            text("""
                SELECT id, episode_number
                FROM bucket_list_episodes
                WHERE video_id = :video_id
                LIMIT 1
            """),
            {"video_id": video_id}
        ).mappings().first()

        if not episode:
            return None

        # 2️⃣ Get tasks
        tasks = conn.execute(
            text("""
                SELECT
                    task_order,
                    task_text,
                    completed,
                    completion_note
                FROM bucket_list_tasks
                WHERE episode_id = :episode_id
                ORDER BY task_order
            """),
            {"episode_id": episode["id"]}
        ).mappings().all()

        if not tasks:
            return None

        return {
            "episode_number": episode["episode_number"],
            "tasks": [dict(t) for t in tasks]
        }

def get_stereotypes_episodes():
    with engine.connect() as conn:
        rows = conn.execute(
            text("""
                SELECT
                    se.id,
                    se.video_id,
                    se.episode_number,
                    se.theme,
                    v.title,
                    v.youtube_video_id,
                    v.published_at,
                    COUNT(ss.id) AS segment_count
                FROM stereotypes_episodes se
                JOIN videos v
                    ON v.id = se.video_id
                LEFT JOIN stereotype_segments ss
                    ON ss.episode_id = se.id
                GROUP BY
                    se.id,
                    se.video_id,
                    se.episode_number,
                    se.theme,
                    v.title,
                    v.youtube_video_id,
                    v.published_at
                ORDER BY se.episode_number DESC
            """)
        ).mappings().all()

        return [dict(row) for row in rows]

def get_recurring_stereotype(recurring_id: int):
    with engine.connect() as conn:

        recurring = conn.execute(
            text("""
                SELECT
                    id,
                    name
                FROM recurring_stereotypes
                WHERE id = :recurring_id
                LIMIT 1
            """),
            {"recurring_id": recurring_id}
        ).mappings().first()

        if not recurring:
            return None

        rows = conn.execute(
            text("""
                SELECT
                    ss.id AS segment_id,
                    ss.segment_order,
                    ss.name AS segment_name,
                    ss.timestamp_seconds,
                    ss.notes,

                    se.id AS episode_id,
                    se.episode_number,
                    se.theme,

                    v.id AS video_id,
                    v.title AS video_title,
                    v.youtube_video_id,
                    v.published_at,

                    p.id AS main_performer_id,
                    p.name AS main_performer

                FROM stereotype_segments ss

                JOIN stereotypes_episodes se
                    ON se.id = ss.episode_id

                JOIN videos v
                    ON v.id = se.video_id

                LEFT JOIN players p
                    ON p.id = ss.performer_id

                WHERE ss.recurring_id = :recurring_id

                ORDER BY
                    se.episode_number,
                    ss.segment_order
            """),
            {"recurring_id": recurring_id}
        ).mappings().all()

        appearances = []

        for row in rows:
            other_performers = conn.execute(
                text("""
                    SELECT
                        p.id,
                        p.name
                    FROM stereotype_segment_performers ssp
                    JOIN players p
                        ON p.id = ssp.player_id
                    WHERE ssp.segment_id = :segment_id
                    ORDER BY p.name
                """),
                {"segment_id": row["segment_id"]}
            ).mappings().all()

            appearance = dict(row)

            appearance["other_performers"] = [
                {
                    "id": performer["id"],
                    "name": performer["name"]
                }
                for performer in other_performers
            ]

            appearances.append(appearance)

        return {
            "id": recurring["id"],
            "name": recurring["name"],
            "appearance_count": len(appearances),
            "appearances": appearances
        }

def get_stereotype_performers():
    with engine.connect() as conn:
        rows = conn.execute(
            text("""
                WITH performer_appearances AS (

                    -- Main performers
                    SELECT
                        ss.id AS segment_id,
                        ss.episode_id,
                        ss.performer_id AS player_id
                    FROM stereotype_segments ss
                    WHERE ss.performer_id IS NOT NULL

                    UNION

                    -- Secondary performers
                    SELECT
                        ss.id AS segment_id,
                        ss.episode_id,
                        ssp.player_id
                    FROM stereotype_segment_performers ssp
                    JOIN stereotype_segments ss
                        ON ss.id = ssp.segment_id
                )

                SELECT
                    p.id,
                    p.name,
                    p.slug,
                    COUNT(DISTINCT pa.segment_id) AS stereotype_count,
                    COUNT(DISTINCT pa.episode_id) AS episode_count
                FROM performer_appearances pa

                JOIN players p
                    ON p.id = pa.player_id

                GROUP BY
                    p.id,
                    p.name,
                    p.slug

                ORDER BY
                    COUNT(DISTINCT pa.segment_id) DESC,
                    p.name
            """)
        ).mappings().all()

        return [dict(row) for row in rows]

def get_stereotype_performer_view(player_id: int):
    with engine.connect() as conn:

        performer = conn.execute(
            text("""
                SELECT
                    p.id,
                    p.name,
                    p.slug
                FROM players p
                WHERE p.id = :player_id
            """),
            {"player_id": player_id}
        ).mappings().first()

        if not performer:
            return None

        appearances = conn.execute(
            text("""
                WITH performer_appearances AS (

                    -- Main performer
                    SELECT
                        ss.id AS segment_id,
                        TRUE AS is_main_performer
                    FROM stereotype_segments ss
                    WHERE ss.performer_id = :player_id

                    UNION

                    -- Secondary performer
                    SELECT
                        ssp.segment_id,
                        FALSE AS is_main_performer
                    FROM stereotype_segment_performers ssp
                    WHERE ssp.player_id = :player_id
                )

                SELECT
                    ss.id AS segment_id,
                    ss.segment_order,
                    ss.name AS segment_name,
                    ss.notes,
                    ss.timestamp_seconds,

                    pa.is_main_performer,

                    se.id AS episode_id,
                    se.episode_number,
                    se.theme,
                    se.video_id,

                    v.title AS video_title,
                    v.youtube_video_id,
                    v.published_at,

                    rs.id AS recurring_id,
                    rs.name AS recurring_name

                FROM performer_appearances pa

                JOIN stereotype_segments ss
                    ON ss.id = pa.segment_id

                JOIN stereotypes_episodes se
                    ON se.id = ss.episode_id

                JOIN videos v
                    ON v.id = se.video_id

                LEFT JOIN recurring_stereotypes rs
                    ON rs.id = ss.recurring_id

                ORDER BY
                    se.episode_number DESC,
                    ss.segment_order
            """),
            {"player_id": player_id}
        ).mappings().all()

        if not appearances:
            return None

        episode_count = len({
            appearance["episode_id"]
            for appearance in appearances
        })

        return {
            "id": performer["id"],
            "name": performer["name"],
            "slug": performer["slug"],
            "appearance_count": len(appearances),
            "episode_count": episode_count,
            "appearances": [dict(row) for row in appearances]
        }

def get_recurring_stereotypes():
    with engine.connect() as conn:
        rows = conn.execute(
            text("""
                SELECT
                    rs.id,
                    rs.name,

                    COUNT(ss.id) AS appearance_count,

                    COUNT(DISTINCT se.id) AS episode_count,

                    ARRAY_AGG(
                        DISTINCT se.episode_number
                        ORDER BY se.episode_number
                    ) FILTER (
                        WHERE se.episode_number IS NOT NULL
                    ) AS episode_numbers

                FROM recurring_stereotypes rs

                LEFT JOIN stereotype_segments ss
                    ON ss.recurring_id = rs.id

                LEFT JOIN stereotypes_episodes se
                    ON se.id = ss.episode_id

                GROUP BY
                    rs.id,
                    rs.name

                ORDER BY
                    COUNT(ss.id) DESC,
                    rs.name
            """)
        ).mappings().all()

        return [dict(row) for row in rows]



def get_stereotypes_view(video_id: int):
    with engine.connect() as conn:

        # 1️⃣ Find episode
        episode = conn.execute(
            text("""
                SELECT id, episode_number, theme
                FROM stereotypes_episodes
                WHERE video_id = :video_id
                LIMIT 1
            """),
            {"video_id": video_id}
        ).mappings().first()

        if not episode:
            return None

        # 2️⃣ Get segments
        segments = conn.execute(
            text("""
                SELECT
                    s.id,
                    s.segment_order,
                    s.name,
                    s.timestamp_seconds,
                    s.notes,

                    p.id AS main_performer_id,
                    p.name AS main_performer,

                    r.id AS recurring_id,
                    r.name AS recurring_name

                FROM stereotype_segments s

                LEFT JOIN players p
                    ON p.id = s.performer_id

                LEFT JOIN recurring_stereotypes r
                    ON r.id = s.recurring_id

                WHERE s.episode_id = :episode_id
                ORDER BY s.segment_order
            """),
            {"episode_id": episode["id"]}
        ).mappings().all()

        formatted_segments = []

        for seg in segments:

            other_performers = conn.execute(
                text("""
                    SELECT
                        p.id,
                        p.name
                    FROM stereotype_segment_performers ssp
                    JOIN players p
                        ON p.id = ssp.player_id
                    WHERE ssp.segment_id = :segment_id
                    ORDER BY p.name
                """),
                {"segment_id": seg["id"]}
            ).mappings().all()

            formatted_segments.append({
                "id": seg["id"],
                "segment_order": seg["segment_order"],
                "name": seg["name"],
                "timestamp_seconds": seg["timestamp_seconds"],
                "notes": seg["notes"],

                "main_performer_id": seg["main_performer_id"],
                "main_performer": seg["main_performer"],

                "other_performers": [
                    {
                        "id": p["id"],
                        "name": p["name"]
                    }
                    for p in other_performers
                ],

                "recurring_id": seg["recurring_id"],
                "recurring_name": seg["recurring_name"]
            })

        return {
            "id": episode["id"],
            "episode_number": episode["episode_number"],
            "theme": episode["theme"],
            "segments": formatted_segments
        }

def get_stereotype_video_id(episode_id: int):
    sql = text("""
        SELECT video_id
        FROM stereotypes_episodes
        WHERE id = :episode_id
    """)

    with engine.connect() as conn:
        return conn.execute(
            sql,
            {"episode_id": episode_id},
        ).scalar_one_or_none()
        
def get_song_detail(song_id: int):
    sql = text("""
    SELECT
        s.id               AS song_id,
        s.title            AS song_title,
        s.spotify_track_id AS spotify_track_id,
        s.source_type      AS source_type,
        s.source_url       AS source_url,
        s.notes            AS notes,

        a.name             AS artist_name,
        sa.artist_order    AS artist_order,

        v.id               AS video_id,
        v.title            AS video_title,
        v.youtube_video_id AS youtube_video_id

    FROM songs s
    LEFT JOIN song_artists sa ON sa.song_id = s.id
    LEFT JOIN artists a       ON a.id = sa.artist_id
    LEFT JOIN video_songs vs  ON vs.song_id = s.id
    LEFT JOIN videos v        ON v.id = vs.video_id

    WHERE s.id = :song_id
    ORDER BY sa.artist_order, v.published_at;
    """)

    with engine.connect() as conn:
        rows = conn.execute(sql, {"song_id": song_id}).mappings().all()

    if not rows:
        return None

    song = {
    "id": rows[0]["song_id"],
    "title": rows[0]["song_title"],
    "spotify_track_id": rows[0]["spotify_track_id"],
    "source_type": rows[0]["source_type"],
    "source_url": rows[0]["source_url"],
    "notes": rows[0]["notes"],
    "artists": [],
    "videos": []
    }

    seen_artists = set()
    seen_videos = set()

    for row in rows:
        if row["artist_name"] and row["artist_name"] not in seen_artists:
            song["artists"].append(row["artist_name"])
            seen_artists.add(row["artist_name"])

        if row["video_id"] and row["video_id"] not in seen_videos:
            song["videos"].append({
                "id": row["video_id"],
                "title": row["video_title"],
                "youtube_video_id": row["youtube_video_id"]
            })
            seen_videos.add(row["video_id"])

    return song

def search_songs(query: str, limit: int | None = 50):
    sql = text("""
    SELECT
        s.id,
        s.title,
        s.spotify_track_id,
        array_agg(a.name ORDER BY sa.artist_order) AS artists
    FROM songs s
    JOIN song_artists sa ON sa.song_id = s.id
    JOIN artists a ON a.id = sa.artist_id
    WHERE unaccent(lower(s.title))
        LIKE unaccent(lower(:q))
    GROUP BY s.id
    ORDER BY s.title
    LIMIT :limit
    """)

    with engine.connect() as conn:
        rows = conn.execute(
            sql,
            {
                "q": f"%{query}%",
                "limit": limit
            }
        ).mappings().all()

    return [
        {
            "id": row["id"],
            "title": row["title"],
            "spotify_track_id": row["spotify_track_id"],
            "artists": row["artists"],
        }
        for row in rows
    ]

def get_all_artists():
    sql = text("""
        SELECT
            a.id,
            a.name,

            CASE
                WHEN LEFT(a.name, 1) ~* '^[A-Z]$'
                    THEN UPPER(LEFT(a.name, 1))
                ELSE '#'
            END AS letter_group,

            COUNT(DISTINCT sa.song_id) AS song_count

        FROM artists a

        LEFT JOIN song_artists sa
            ON sa.artist_id = a.id

        GROUP BY a.id, a.name

        ORDER BY
            CASE
                WHEN LEFT(a.name, 1) ~* '^[A-Z]$' THEN 1
                ELSE 0
            END,
            UPPER(a.name)
    """)

    with engine.connect() as conn:
        rows = conn.execute(sql).mappings().all()

    return [dict(row) for row in rows]

def get_artist_letters():
    sql = text("""
        WITH available_groups AS (
            SELECT DISTINCT
                CASE
                    WHEN LEFT(name, 1) ~* '[A-Z]'
                        THEN UPPER(LEFT(name, 1))
                    ELSE '#'
                END AS letter
            FROM artists
            WHERE name IS NOT NULL
              AND name <> ''
        ),
        letters AS (
            SELECT
                '#' AS letter,
                'number' AS anchor,
                0 AS sort_order

            UNION ALL

            SELECT
                chr(n) AS letter,
                chr(n) AS anchor,
                n - 64 AS sort_order
            FROM generate_series(65, 90) AS n
        )
        SELECT
            l.letter,
            l.anchor,
            (ag.letter IS NOT NULL) AS available
        FROM letters l
        LEFT JOIN available_groups ag
            ON ag.letter = l.letter
        ORDER BY l.sort_order
    """)

    with engine.connect() as conn:
        rows = conn.execute(sql).mappings().all()

    return [dict(row) for row in rows]

def get_all_songs():
    sql = text("""
        SELECT
            s.id,
            s.title,
            s.spotify_track_id,

            CASE
                WHEN LEFT(s.title, 1) ~* '[A-Z]'
                    THEN UPPER(LEFT(s.title, 1))
                ELSE '#'
            END AS letter_group,

            array_agg(
                a.name
                ORDER BY sa.artist_order
            ) AS artists

        FROM songs s

        JOIN song_artists sa
            ON sa.song_id = s.id

        JOIN artists a
            ON a.id = sa.artist_id

        GROUP BY s.id

        ORDER BY
            CASE
                WHEN LEFT(s.title, 1) ~* '[A-Z]'
                    THEN ASCII(UPPER(LEFT(s.title, 1)))
                ELSE 0
            END,
            s.title
    """)

    with engine.connect() as conn:
        rows = conn.execute(sql).mappings().all()

    return [
        {
            "id": row["id"],
            "title": row["title"],
            "spotify_track_id": row["spotify_track_id"],
            "letter_group": row["letter_group"],
            "artists": row["artists"],
        }
        for row in rows
    ]

def get_song_letters():
    sql = text("""
        WITH available_groups AS (
            SELECT DISTINCT
                CASE
                    WHEN LEFT(title, 1) ~* '[A-Z]'
                        THEN UPPER(LEFT(title, 1))
                    ELSE '#'
                END AS letter
            FROM songs
            WHERE title IS NOT NULL
              AND title <> ''
        ),
        letters AS (
            SELECT
                '#' AS letter,
                'number' AS anchor,
                0 AS sort_order

            UNION ALL

            SELECT
                chr(n) AS letter,
                chr(n) AS anchor,
                n - 64 AS sort_order
            FROM generate_series(65, 90) AS n
        )
        SELECT
            l.letter,
            l.anchor,
            (ag.letter IS NOT NULL) AS available
        FROM letters l
        LEFT JOIN available_groups ag
            ON ag.letter = l.letter
        ORDER BY l.sort_order
    """)

    with engine.connect() as conn:
        rows = conn.execute(sql).mappings().all()

    return [
        {
            "letter": row["letter"],
            "anchor": row["anchor"],
            "available": row["available"],
        }
        for row in rows
    ]

def get_song_by_track_id(track_id: str):
    sql = text("""
        SELECT
          s.title,
          s.spotify_track_id,
          array_agg(a.name ORDER BY sa.artist_order) AS artists
        FROM songs s
        JOIN song_artists sa ON sa.song_id = s.id
        JOIN artists a ON a.id = sa.artist_id
        WHERE s.spotify_track_id = :track_id
        GROUP BY s.id
        LIMIT 1
    """)

    with engine.connect() as conn:
        row = conn.execute(
            sql,
            {"track_id": track_id}
        ).mappings().first()

    if not row:
        return None

    return {
        "title": row["title"],
        "spotify_track_id": row["spotify_track_id"],
        "artists": row["artists"],
    }

def search_artists(query: str, limit: int | None = 50):
    sql = text("""
        SELECT
          a.id,
          a.name,
          a.spotify_artist_id,
          COUNT(DISTINCT sa.song_id) AS song_count
        FROM artists a
        LEFT JOIN song_artists sa ON sa.artist_id = a.id
        WHERE unaccent(lower(a.name))
              LIKE unaccent(lower(:q))
        GROUP BY a.id
        ORDER BY a.name
        LIMIT :limit
    """)

    with engine.connect() as conn:
        rows = conn.execute(
            sql,
            {
                "q": f"%{query}%",
                "limit": limit
            }
        ).mappings().all()

    return [
        {
            "id": row["id"],
            "name": row["name"],
            "spotify_artist_id": row["spotify_artist_id"],
            "song_count": row["song_count"],
        }
        for row in rows
    ]

def search_videos(query: str, limit: int | None = 50, channel_id: int | None = None):
    sql = text("""
        SELECT
          v.id,
          v.title,
          v.youtube_video_id,
          v.published_at,
          COUNT(DISTINCT vs.song_id) AS song_count
        FROM videos v
        LEFT JOIN video_songs vs ON vs.video_id = v.id
        WHERE v.availability_status = 'Public'
          AND (CAST(:channel_id AS integer) IS NULL OR v.channel_id = :channel_id)
          AND unaccent(lower(v.title))
              LIKE unaccent(lower(:q))
        GROUP BY v.id
        ORDER BY v.published_at DESC
        LIMIT :limit
    """)

    with engine.connect() as conn:
        rows = conn.execute(
            sql,
            {
                "q": f"%{query}%",
                "limit": limit,
                "channel_id": channel_id
            }
        ).mappings().all()

    return [
        {
            "id": row["id"],
            "title": row["title"],
            "youtube_video_id": row["youtube_video_id"],
            "published_at": row["published_at"],
            "song_count": row["song_count"],
        }
        for row in rows
    ]

def search_battles(query: str, limit: int | None = 50):
    sql = text("""
        SELECT
            b.id AS battle_id,
            b.video_id,
            v.title,
            v.youtube_video_id,
            v.published_at,
            b.description
        FROM battles b
        JOIN videos v
            ON v.id = b.video_id
        WHERE v.availability_status = 'Public'
            AND (
                unaccent(lower(v.title))
                    LIKE unaccent(lower(:q))
                OR unaccent(lower(COALESCE(b.description, '')))
                    LIKE unaccent(lower(:q))
            )
        ORDER BY v.published_at DESC
        LIMIT :limit;
    """)

    with engine.connect() as conn:
        rows = conn.execute(
            sql,
            {
                "q": f"%{query}%",
                "limit": limit,
            }
        ).mappings().all()

    return [dict(row) for row in rows]

def search_players(query: str, limit: int | None = 50):
    sql = text("""
        SELECT id, name, slug
        FROM players
        WHERE unaccent(lower(name))
              LIKE unaccent(lower(:q))
        ORDER BY name
        LIMIT :limit;
    """)
    with engine.connect() as conn:
        rows = conn.execute(
            sql,
            {
                "q":f"%{query}%",
                "limit":limit
            }
        ).mappings().all()
    #print(rows)
    return [dict(row) for row in rows]

def search_stereotype_segments(query: str, limit: int = 50):
    sql = text("""
        SELECT
            ss.id AS segment_id,
            ss.name,
            ss.segment_order,
            se.id AS episode_id,
            se.episode_number,
            se.theme,
            se.video_id
        FROM stereotype_segments ss
        JOIN stereotypes_episodes se
            ON se.id = ss.episode_id
        WHERE unaccent(lower(ss.name))
                LIKE unaccent(lower(:q))
        ORDER BY se.episode_number DESC, ss.segment_order
        LIMIT :limit;
    """)
    with engine.connect() as conn:
        rows = conn.execute(
            sql,
            {
                "q":f"%{query}%",
                "limit":limit
            }
        ).mappings().all()
    #print(rows)
    return [dict(row) for row in rows]

def search_recurring_stereotypes(query: str, limit: int = 50):
    sql = text("""
        SELECT
            rs.id,
            rs.name,
            rs.description
        FROM recurring_stereotypes rs
        WHERE unaccent(lower(rs.name))
              LIKE unaccent(lower(:q))
        ORDER BY rs.name
        LIMIT :limit;
    """)
    with engine.connect() as conn:
        rows = conn.execute(
            sql,
            {
                "q":f"%{query}%",
                "limit":limit
            }
        ).mappings().all()
    return [dict(row) for row in rows]


def get_video_detail(video_id: int):
    sql = text("""
        SELECT
          s.title,
          s.spotify_track_id,
          array_agg(a.name ORDER BY sa.artist_order) AS artists
        FROM video_songs vs
        JOIN songs s ON s.id = vs.song_id
        JOIN song_artists sa ON sa.song_id = s.id
        JOIN artists a ON a.id = sa.artist_id
        WHERE vs.video_id = :video_id
        GROUP BY s.id
        ORDER BY s.title
    """)

    with engine.connect() as conn:
        rows = conn.execute(
            sql,
            {"video_id": video_id}
        ).mappings().all()

    return [
        {
            "title": row["title"],
            "spotify_track_id": row["spotify_track_id"],
            "artists": row["artists"],
        }
        for row in rows
    ]


def get_video_detail_page(video_id: int):
    sql = text("""
        SELECT
            v.id                      AS video_id,
            v.channel_id              AS channel_id,
            yc.title                  AS channel_title,
            v.title                   AS video_title,
            v.youtube_video_id        AS youtube_video_id,
            v.published_at            AS published_at,
            v.original_published_date AS original_published_date,
            v.availability_status     AS availability_status,
            v.is_archived             AS is_archived,
            v.metadata_source         AS metadata_source,
            v.wayback_url             AS wayback_url,
            v.last_verified_at        AS last_verified_at,

            s.id                      AS song_id,
            s.title                   AS song_title,
            s.spotify_track_id        AS spotify_track_id,

            a.name                    AS artist_name,
            a.id                      AS artist_id

        FROM videos v
        LEFT JOIN youtube_channels yc ON yc.id = v.channel_id

        LEFT JOIN video_songs vs
            ON vs.video_id = v.id

        LEFT JOIN songs s
            ON s.id = vs.song_id

        LEFT JOIN song_artists sa
            ON sa.song_id = s.id

        LEFT JOIN artists a
            ON a.id = sa.artist_id

        WHERE v.id = :video_id

        ORDER BY
            COALESCE(vs.song_order, s.id),
            sa.artist_order
    """)

    with engine.connect() as conn:
        rows = conn.execute(
            sql,
            {"video_id": video_id}
        ).mappings().all()

        source_rows = conn.execute(
            text("""
                SELECT
                    ss.song_id,
                    ss.platform,
                    ss.external_id,
                    ss.url,
                    ss.version_title,
                    ss.match_type
                FROM song_sources ss
                JOIN video_songs vs
                    ON vs.song_id = ss.song_id
                WHERE vs.video_id = :video_id
                ORDER BY
                    ss.song_id,
                    CASE ss.match_type
                        WHEN 'exact' THEN 1
                        WHEN 'alternative' THEN 2
                        ELSE 3
                    END,
                    ss.id
            """),
            {"video_id": video_id}
        ).mappings().all()
    if not rows:
        return None

    video = {
        "id": rows[0]["video_id"],
        "channel_id": rows[0]["channel_id"],
        "channel_title": rows[0]["channel_title"],
        "title": rows[0]["video_title"],
        "youtube_video_id": rows[0]["youtube_video_id"],
        "published_at": rows[0]["published_at"],
        "original_published_date": rows[0]["original_published_date"],
        "availability_status": rows[0]["availability_status"],
        "is_archived": rows[0]["is_archived"],
        "metadata_source": rows[0]["metadata_source"],
        "wayback_url": rows[0]["wayback_url"],
        "last_verified_at": rows[0]["last_verified_at"],
        "songs": {}
    }

    for row in rows:
        if row["song_id"] is None:
            continue

        song = video["songs"].setdefault(
            row["song_id"],
            {
                "id": row["song_id"],
                "title": row["song_title"],
                "spotify_track_id": row["spotify_track_id"],
                "artists": [],
                "sources": []
            }
        )

        if row["artist_name"]:
            song["artists"].append({
                "id": row["artist_id"],
                "name": row["artist_name"],
            })
    for row in source_rows:
        song = video["songs"].get(row["song_id"])

        if song is None:
            continue

        song["sources"].append({
            "platform": row["platform"],
            "external_id": row["external_id"],
            "url": row["url"],
            "version_title": row["version_title"],
            "match_type": row["match_type"],
        })

    video["songs"] = list(video["songs"].values())

    return video


def get_artist_detail(artist_id: int):
    sql = text("""
        SELECT
          a.id                AS artist_id,
          a.name              AS artist_name,
          a.spotify_artist_id AS spotify_artist_id,

          s.id                AS song_id,
          s.title             AS song_title,
          s.spotify_track_id  AS spotify_track_id,

          v.id                AS video_id,
          v.title             AS video_title,
          v.youtube_video_id  AS youtube_video_id

        FROM artists a
        LEFT JOIN song_artists sa ON sa.artist_id = a.id
        LEFT JOIN songs s         ON s.id = sa.song_id
        LEFT JOIN video_songs vs  ON vs.song_id = s.id
        LEFT JOIN videos v        ON v.id = vs.video_id

        WHERE a.id = :artist_id
        ORDER BY s.title, v.title
    """)

    with engine.connect() as conn:
        rows = conn.execute(
            sql,
            {"artist_id": artist_id}
        ).mappings().all()

    if not rows:
        return None

    artist = {
        "id": rows[0]["artist_id"],
        "name": rows[0]["artist_name"],
        "spotify_artist_id": rows[0]["spotify_artist_id"],
        "songs": {}
    }

    for row in rows:
        if row["song_id"] is None:
            continue

        song = artist["songs"].setdefault(
            row["song_id"],
            {
                "id": row["song_id"],
                "title": row["song_title"],
                "spotify_track_id": row["spotify_track_id"],
                "videos": []
            }
        )

        if row["video_id"]:
            song["videos"].append({
                "title": row["video_title"],
                "youtube_video_id": row["youtube_video_id"]
            })

    # Convert songs dict → list
    artist["songs"] = list(artist["songs"].values())

    return artist

def list_video_categories():
    sql = text("""
      SELECT slug, title, description
      FROM video_categories
      WHERE is_active = true
      ORDER BY sort_order, title
    """)
    with engine.connect() as conn:
        return conn.execute(sql).mappings().all()

def get_video_category_by_slug(slug: str):
    sql = text("""
      SELECT id, slug, title, description
      FROM video_categories
      WHERE slug = :slug AND is_active = true
      LIMIT 1
    """)
    with engine.connect() as conn:
        return conn.execute(sql, {"slug": slug}).mappings().first()

def get_videos(limit: int | None = 50, offset: int = 0):
    sql = text("""
        SELECT
            v.id,
            v.title,
            v.published_at,
            COUNT(vs.song_id) AS song_count
        FROM videos v
        LEFT JOIN video_songs vs
            ON vs.video_id = v.id
        WHERE v.availability_status = 'Public'
          AND v.channel_id = 1
        GROUP BY v.id
        ORDER BY v.published_at DESC
        LIMIT :limit
        OFFSET :offset
    """)

    with engine.connect() as conn:
        rows = conn.execute(
            sql,
            {
                "limit": limit,
                "offset": offset
            }
        ).mappings().all()

    return [dict(row) for row in rows]


def get_video_count():
    sql = text("""
        SELECT COUNT(*)
        FROM videos
        WHERE availability_status = 'Public'
          AND channel_id = 1
    """)

    with engine.connect() as conn:
        return conn.execute(sql).scalar_one()

def list_videos_for_category(category_id: int, q: str | None = None):
    sql = text("""
        SELECT
          v.id,
          v.title,
          v.published_at,
          COUNT(DISTINCT vs.song_id) AS song_count
        FROM video_category_videos vcv
        JOIN videos v ON v.id = vcv.video_id
        LEFT JOIN video_songs vs ON vs.video_id = v.id
        WHERE vcv.category_id = :category_id
            AND v.availability_status = 'Public'
            AND (
                CAST(:q AS text) IS NULL
                OR v.title ILIKE '%' || :q || '%'
            )
        GROUP BY v.id, vcv.rank
        ORDER BY
          vcv.rank NULLS LAST,
          v.published_at DESC NULLS LAST,
          v.id DESC
    """)

    params = {
        "category_id": category_id,
        "q": q.strip() if q and q.strip() else None
    }

    with engine.connect() as conn:
        return conn.execute(sql, params).mappings().all()

def get_player_detail(*, player_id: int | None = None, slug: str | None = None):
    if player_id is not None:
        where_clause = "p.id = :value"
        value = player_id
    elif slug is not None:
        where_clause = "p.slug = :value"
        value = slug
    else:
        raise ValueError("player_id or slug is required")
    sql = text(f"""
            SELECT
                p.id,
                p.name,
                p.full_name,
                p.nickname,
                p.hometown,
                p.birthday,
                p.bio,
                p.image_url,
                p.accent_color,
                p.slug,

                (
                    SELECT COUNT(DISTINCT bp.battle_id)
                    FROM battle_players bp
                    WHERE bp.player_id = p.id
                ) AS total_battles,

                (
                    SELECT COUNT(DISTINCT bp.battle_id)
                    FROM battle_players bp
                    JOIN battles b ON b.id = bp.battle_id
                    WHERE bp.player_id = p.id
                      AND b.winner_status IN ('declared', 'tie')
                ) AS decided_battles,

                (
                    SELECT COUNT(DISTINCT br.battle_id)
                    FROM battle_results br
                    JOIN battles b ON b.id = br.battle_id
                    WHERE br.placement = 1
                      AND b.winner_status IN ('declared', 'tie')
                      AND (
                          br.player_id = p.id
                          OR EXISTS (
                              SELECT 1
                              FROM v_battle_final_team_members btm
                              JOIN battle_players winner_bp
                                  ON winner_bp.id = btm.battle_player_id
                              WHERE btm.team_id = br.battle_team_id
                                AND winner_bp.player_id = p.id
                          )
                      )
                ) AS total_wins,

                ROUND(
                    (
                        (
                            SELECT COUNT(DISTINCT br.battle_id)
                            FROM battle_results br
                            JOIN battles b ON b.id = br.battle_id
                            WHERE br.placement = 1
                              AND b.winner_status IN ('declared', 'tie')
                              AND (
                                  br.player_id = p.id
                                  OR EXISTS (
                                      SELECT 1
                                      FROM v_battle_final_team_members btm
                                      JOIN battle_players winner_bp
                                          ON winner_bp.id = btm.battle_player_id
                                      WHERE btm.team_id = br.battle_team_id
                                        AND winner_bp.player_id = p.id
                                  )
                              )
                        ) * 100.0
                    )
                    /
                    NULLIF(
                        (
                            SELECT COUNT(DISTINCT bp.battle_id)
                            FROM battle_players bp
                            JOIN battles b ON b.id = bp.battle_id
                            WHERE bp.player_id = p.id
                              AND b.winner_status IN ('declared', 'tie')
                        ),
                        0
                    ),
                    1
                ) AS win_rate

            FROM players p
            WHERE {where_clause}
            LIMIT 1
        """)

    with engine.connect() as conn:
        row = conn.execute(
            sql,
            {"value": value}
        ).mappings().first()

    if not row:
        return None

    return dict(row)

def get_player_by_slug(slug: str):
    return get_player_detail(slug=slug)

def get_player_by_id(player_id: int):
    return get_player_detail(player_id=player_id)

def get_recent_battles_for_player(player_id: int, limit: int | None = 10):
    sql = text("""
        SELECT DISTINCT
            b.id AS battle_id,
            b.video_id,
            v.title,
            v.published_at,
            bp.accent_color,

            EXISTS (
                SELECT 1
                FROM battle_results br
                WHERE br.battle_id = b.id
                  AND br.placement = 1
                  AND (
                      br.player_id = :player_id
                      OR EXISTS (
                          SELECT 1
                          FROM v_battle_final_team_members btm
                          JOIN battle_players winner_bp
                              ON winner_bp.id = btm.battle_player_id
                          WHERE btm.team_id = br.battle_team_id
                            AND winner_bp.player_id = :player_id
                      )
                  )
            ) AS won

        FROM battle_players bp
        JOIN battles b
            ON b.id = bp.battle_id
        JOIN videos v
            ON v.id = b.video_id
        WHERE bp.player_id = :player_id
        ORDER BY v.published_at DESC
        LIMIT :limit
    """)

    with engine.connect() as conn:
        return [
            dict(row)
            for row in conn.execute(
                sql,
                {
                    "player_id": player_id,
                    "limit": limit,
                }
            ).mappings()
        ]

def list_players():
    sql = text("""
        SELECT
            name,
            full_name,
            nickname,
            slug,
            accent_color,
            image_url
        FROM players
        WHERE slug IS NOT NULL
        ORDER BY id
        LIMIT 5
    """)

    with engine.connect() as conn:
        rows = conn.execute(sql).mappings().all()

    return [dict(r) for r in rows]


def get_stereotype_appearances_for_player(player_id: int, limit: int | None = 10):
    sql = text("""
        SELECT
            ss.id AS segment_id,
            ss.segment_order,
            ss.name,
            se.episode_number,
            se.theme,
            se.video_id,
            v.title,
            v.published_at
        FROM stereotype_segments ss
        JOIN stereotypes_episodes se
            ON ss.episode_id = se.id
        JOIN videos v
            ON v.id = se.video_id
        WHERE
            ss.performer_id = :player_id
            OR EXISTS (
                SELECT 1
                FROM stereotype_segment_performers ssp
                WHERE ssp.segment_id = ss.id
                  AND ssp.player_id = :player_id
            )
        ORDER BY v.published_at DESC, ss.segment_order
        LIMIT :limit;
    """)
    with engine.connect() as conn:
        return [
            dict(row)
            for row in conn.execute(
                sql,
                {
                    "player_id": player_id,
                    "limit": limit,
                }
            ).mappings()
        ]


def get_video_id_by_youtube_id(youtube_video_id: str):
    with engine.connect() as conn:
        return conn.execute(
            text("""
                SELECT id
                FROM videos
                WHERE youtube_video_id = :youtube_video_id
            """),
            {
                "youtube_video_id": youtube_video_id
            }
        ).scalar_one_or_none()


# Head-to-Head: one row per original Dude Perfect member, with wins deduplicated
# at the player + battle level (a member can have both a team and individual win).
def get_head_to_head_battle_stats():
    sql = text("""
        WITH selected_players AS (
            SELECT
                id,
                name,
                full_name,
                slug,
                accent_color,
                image_url
            FROM players
            WHERE slug IN (
                'tyler-toney',
                'cory-cotton',
                'coby-cotton',
                'cody-jones',
                'garrett-hilbert'
            )
        ),

        -- ==========================================
        -- Battle Statistics
        -- ==========================================

        appearances AS (
            SELECT DISTINCT
                bp.player_id,
                bp.battle_id,
                b.winner_status
            FROM battle_players bp
            JOIN battles b ON b.id = bp.battle_id
        ),

        individual_wins AS (
            SELECT DISTINCT
                br.player_id,
                br.battle_id
            FROM battle_results br
            JOIN battles b ON b.id = br.battle_id
            WHERE br.player_id IS NOT NULL
              AND br.placement = 1
              AND b.winner_status IN ('declared', 'tie')
        ),

        team_wins AS (
            SELECT DISTINCT
                bp.player_id,
                bt.battle_id
            FROM battle_results br

            JOIN battle_teams bt
                ON bt.id = br.battle_team_id

            JOIN v_battle_final_team_members btm
                ON btm.team_id = bt.id

            JOIN battle_players bp
                ON bp.id = btm.battle_player_id

            JOIN battles b ON b.id = br.battle_id

            WHERE br.battle_team_id IS NOT NULL
              AND br.placement = 1
              AND b.winner_status IN ('declared', 'tie')
        ),

        counts AS (
            SELECT
                a.player_id,

                COUNT(*) AS appearances,

                COUNT(*) FILTER (
                    WHERE a.winner_status IN ('declared', 'tie')
                ) AS decided_battles,

                COUNT(*) FILTER (
                    WHERE iw.battle_id IS NOT NULL
                ) AS individual_wins,

                COUNT(*) FILTER (
                    WHERE tw.battle_id IS NOT NULL
                ) AS team_wins,

                COUNT(*) FILTER (
                    WHERE iw.battle_id IS NOT NULL
                       OR tw.battle_id IS NOT NULL
                ) AS total_wins

            FROM appearances a

            LEFT JOIN individual_wins iw
                ON iw.player_id = a.player_id
               AND iw.battle_id = a.battle_id

            LEFT JOIN team_wins tw
                ON tw.player_id = a.player_id
               AND tw.battle_id = a.battle_id

            GROUP BY a.player_id
        ),

        -- ==========================================
        -- Wheel Hosting Statistics
        -- ==========================================

        wheel_hosting AS (
            SELECT
                COALESCE(
                    wh.player_id,
                    pc.portrayed_by_player_id
                ) AS player_id,

                we.id AS wheel_event_id,
                oe.id AS episode_id,
                ost.id AS segment_type_id,
                ost.variant_of

            FROM overtime_wheel_hosts wh

            JOIN overtime_wheel_events we
                ON we.id = wh.wheel_event_id

            JOIN overtime_segments os
                ON os.id = we.segment_id

            JOIN overtime_episodes oe
                ON oe.id = os.episode_id

            JOIN overtime_segment_types ost
                ON ost.id = os.segment_type_id

            LEFT JOIN player_characters pc
                ON pc.id = wh.character_id

            WHERE wh.verified = TRUE
              AND (
                  ost.id = 2
                  OR ost.variant_of = 2
              )
        ),

        wheel_counts AS (
            SELECT
                player_id,

                COUNT(wheel_event_id)
                    AS wheel_events_hosted,

                COUNT(DISTINCT episode_id)
                    AS wheel_episodes_hosted,

                COUNT(wheel_event_id) FILTER (
                    WHERE segment_type_id = 2
                ) AS wheel_unfortunate_hosted,

                COUNT(wheel_event_id) FILTER (
                    WHERE variant_of = 2
                ) AS wheel_variants_hosted

            FROM wheel_hosting

            WHERE player_id IS NOT NULL

            GROUP BY player_id
        ),

        wheel_selections AS (
            SELECT
                selected_player_id AS player_id,
                COUNT(*) AS wheel_times_selected
            FROM overtime_wheel_events
            WHERE selected_player_id IS NOT NULL
            GROUP BY selected_player_id
        ),

        -- ==========================================
        -- Cool Not Cool Statistics
        -- ==========================================

        cool_not_cool_item_votes AS (
            SELECT
                i.id,
                i.presenter_id,

                COUNT(*) FILTER (
                    WHERE v.vote = 'cool'
                ) AS cool_votes,

                COUNT(*) FILTER (
                    WHERE v.vote = 'not_cool'
                ) AS not_cool_votes,

                COUNT(*) FILTER (
                    WHERE v.vote = 'both'
                ) AS both_votes,

                COUNT(*) FILTER (
                    WHERE v.vote = 'suspended'
                ) AS suspended_votes,

                COUNT(*) FILTER (
                    WHERE v.vote = 'na'
                ) AS na_votes

            FROM overtime_cool_not_cool_items i

            LEFT JOIN overtime_cool_not_cool_item_votes v
                ON v.item_id = i.id

            GROUP BY
                i.id,
                i.presenter_id
        ),

        cool_not_cool_presenter_stats AS (
            SELECT
                presenter_id AS player_id,

                COUNT(*) AS items_presented,

                SUM(cool_votes) AS cool_votes_received,

                SUM(not_cool_votes) AS not_cool_votes_received,

                COUNT(*) FILTER (
                    WHERE cool_votes = 5
                      AND not_cool_votes = 0
                      AND both_votes = 0
                      AND suspended_votes = 0
                      AND na_votes = 0
                ) AS super_cool_items,

                COUNT(*) FILTER (
                    WHERE not_cool_votes = 5
                      AND cool_votes = 0
                      AND both_votes = 0
                      AND suspended_votes = 0
                      AND na_votes = 0
                ) AS super_not_cool_items,

                COUNT(*) FILTER (
                    WHERE cool_votes > not_cool_votes
                ) AS cool_majority_items,

                COUNT(*) FILTER (
                    WHERE not_cool_votes > cool_votes
                ) AS not_cool_majority_items

            FROM cool_not_cool_item_votes

            WHERE presenter_id IS NOT NULL

            GROUP BY presenter_id
        ),

        cool_not_cool_voter_stats AS (
            SELECT
                voter_id AS player_id,

                COUNT(*) FILTER (
                    WHERE vote = 'cool'
                ) AS cool_votes_cast,

                COUNT(*) FILTER (
                    WHERE vote = 'not_cool'
                ) AS not_cool_votes_cast

            FROM overtime_cool_not_cool_item_votes

            GROUP BY voter_id
        ),

        -- ==========================================
        -- Betcha Statistics
        -- ==========================================

        betcha_presenter_stats AS (
            SELECT
                presenter_id AS player_id,

                COUNT(*) AS challenges_presented,

                COUNT(*) FILTER (
                    WHERE outcome = TRUE
                ) AS successful_challenges,

                COUNT(*) FILTER (
                    WHERE outcome = FALSE
                ) AS failed_challenges,

                ROUND(
                    100.0 * COUNT(*) FILTER (
                        WHERE outcome = TRUE
                    )
                    / NULLIF(
                        COUNT(*) FILTER (
                            WHERE outcome IS NOT NULL
                        ),
                        0
                    ),
                    2
                ) AS success_rate

            FROM overtime_betcha_events
            WHERE presenter_id IS NOT NULL
            GROUP BY presenter_id
        ),

        betcha_voter_stats AS (
            SELECT
                bv.voter_id AS player_id,

                COUNT(*) AS predictions_made,

                COUNT(*) FILTER (
                    WHERE
                        (bv.vote = 'agree' AND be.outcome = TRUE)
                        OR
                        (bv.vote = 'disagree' AND be.outcome = FALSE)
                ) AS correct_predictions,

                COUNT(*) FILTER (
                    WHERE
                        (bv.vote = 'agree' AND be.outcome = FALSE)
                        OR
                        (bv.vote = 'disagree' AND be.outcome = TRUE)
                ) AS incorrect_predictions,

                ROUND(
                    100.0 * COUNT(*) FILTER (
                        WHERE
                            (bv.vote = 'agree' AND be.outcome = TRUE)
                            OR
                            (bv.vote = 'disagree' AND be.outcome = FALSE)
                    )
                    / NULLIF(
                        COUNT(*) FILTER (
                            WHERE be.outcome IS NOT NULL
                        ),
                        0
                    ),
                    2
                ) AS prediction_accuracy,

                COUNT(*) FILTER (
                    WHERE bv.vote = 'agree'
                ) AS agree_predictions,

                COUNT(*) FILTER (
                    WHERE bv.vote = 'disagree'
                ) AS disagree_predictions

            FROM overtime_betcha_votes bv

            JOIN overtime_betcha_events be
                ON be.segment_id = bv.segment_id

            GROUP BY bv.voter_id
        ),

        -- ==========================================
        -- Get Crafty Statistics
        -- ==========================================

        get_crafty_challenge_events AS (
            SELECT
                gce.id AS event_id,

                COALESCE(
                    gce.continued_from_event_id,
                    gce.id
                ) AS challenge_id,

                gce.winner_id

            FROM overtime_get_crafty_events gce
        ),

        get_crafty_player_events AS (
            SELECT
                gcp.player_id,
                gce.event_id,
                gce.challenge_id,
                gce.winner_id,
                gcp.placement

            FROM overtime_get_crafty_participants gcp

            JOIN get_crafty_challenge_events gce
                ON gce.event_id = gcp.event_id
        ),

        get_crafty_final_results AS (
            SELECT DISTINCT ON (
                player_id,
                challenge_id
            )
                player_id,
                challenge_id,
                winner_id,
                placement

            FROM get_crafty_player_events

            ORDER BY
                player_id,
                challenge_id,
                event_id DESC
        ),

        get_crafty_appearances AS (
            SELECT
                player_id,
                COUNT(*) AS segment_appearances

            FROM get_crafty_player_events

            GROUP BY player_id
        ),

        get_crafty_stats AS (
            SELECT
                fr.player_id,

                COUNT(*) AS challenges_participated,

                COUNT(*) FILTER (
                    WHERE fr.winner_id IS NOT NULL
                ) AS completed_challenges,

                COUNT(*) FILTER (
                    WHERE fr.winner_id = fr.player_id
                ) AS challenges_won,

                COUNT(*) FILTER (
                    WHERE fr.winner_id IS NOT NULL
                      AND fr.winner_id <> fr.player_id
                ) AS challenges_lost,

                ROUND(
                    100.0 * COUNT(*) FILTER (
                        WHERE fr.winner_id = fr.player_id
                    )
                    / NULLIF(
                        COUNT(*) FILTER (
                            WHERE fr.winner_id IS NOT NULL
                        ),
                        0
                    ),
                    2
                ) AS win_rate,

                COUNT(*) FILTER (
                    WHERE fr.placement = 2
                ) AS second_place,

                COUNT(*) FILTER (
                    WHERE fr.placement = 3
                ) AS third_place,

                COUNT(*) FILTER (
                    WHERE fr.placement BETWEEN 1 AND 3
                ) AS podium_finishes,

                ROUND(
                    AVG(fr.placement),
                    2
                ) AS average_placement

            FROM get_crafty_final_results fr

            GROUP BY fr.player_id
        )

        -- ==========================================
        -- Final Player Statistics
        -- ==========================================

        SELECT
            p.id,
            p.name,
            p.full_name,
            p.slug,
            p.accent_color,
            p.image_url,

            -- Battle Statistics
            COALESCE(c.appearances, 0)
                AS appearances,

            COALESCE(c.decided_battles, 0)
                AS decided_battles,

            COALESCE(c.individual_wins, 0)
                AS individual_wins,

            COALESCE(c.team_wins, 0)
                AS team_wins,

            COALESCE(c.total_wins, 0)
                AS total_wins,

            ROUND(
                c.total_wins * 100.0
                / NULLIF(c.decided_battles, 0),
                2
            ) AS win_percentage,

            -- Wheel Hosting Statistics
            COALESCE(wc.wheel_events_hosted, 0)
                AS wheel_events_hosted,

            COALESCE(wc.wheel_episodes_hosted, 0)
                AS wheel_episodes_hosted,

            COALESCE(wc.wheel_unfortunate_hosted, 0)
                AS wheel_unfortunate_hosted,

            COALESCE(wc.wheel_variants_hosted, 0)
                AS wheel_variants_hosted,

            COALESCE(ws.wheel_times_selected, 0)
                AS wheel_times_selected,

            -- ==========================================
            -- Cool Not Cool Statistics
            -- ==========================================

            COALESCE(cncp.items_presented, 0)
                AS cnc_items_presented,

            COALESCE(cncp.cool_votes_received, 0)
                AS cnc_cool_votes_received,

            COALESCE(cncp.not_cool_votes_received, 0)
                AS cnc_not_cool_votes_received,

            COALESCE(cncp.super_cool_items, 0)
                AS cnc_super_cool_items,

            COALESCE(cncp.super_not_cool_items, 0)
                AS cnc_super_not_cool_items,

            COALESCE(cncp.cool_majority_items, 0)
                AS cnc_cool_majority_items,

            COALESCE(cncp.not_cool_majority_items, 0)
                AS cnc_not_cool_majority_items,

            COALESCE(cncv.cool_votes_cast, 0)
                AS cnc_cool_votes_cast,

            COALESCE(cncv.not_cool_votes_cast, 0)
                AS cnc_not_cool_votes_cast,

            -- ==========================================
            -- Betcha Statistics
            -- ==========================================

            COALESCE(bp.challenges_presented, 0)
                AS betcha_challenges_presented,

            COALESCE(bp.successful_challenges, 0)
                AS betcha_successful_challenges,

            COALESCE(bp.failed_challenges, 0)
                AS betcha_failed_challenges,

            COALESCE(bp.success_rate, 0)
                AS betcha_success_rate,

            COALESCE(bv.predictions_made, 0)
                AS betcha_predictions_made,

            COALESCE(bv.correct_predictions, 0)
                AS betcha_correct_predictions,

            COALESCE(bv.incorrect_predictions, 0)
                AS betcha_incorrect_predictions,

            COALESCE(bv.prediction_accuracy, 0)
                AS betcha_prediction_accuracy,

            COALESCE(bv.agree_predictions, 0)
                AS betcha_agree_predictions,

            COALESCE(bv.disagree_predictions, 0)
                AS betcha_disagree_predictions,

            -- ==========================================
            -- Get Crafty Statistics
            -- ==========================================

            COALESCE(gca.segment_appearances, 0)
                AS get_crafty_segment_appearances,

            COALESCE(gc.challenges_participated, 0)
                AS get_crafty_challenges_participated,

            COALESCE(gc.completed_challenges, 0)
                AS get_crafty_completed_challenges,

            COALESCE(gc.challenges_won, 0)
                AS get_crafty_challenges_won,

            COALESCE(gc.challenges_lost, 0)
                AS get_crafty_challenges_lost,

            COALESCE(gc.win_rate, 0)
                AS get_crafty_win_rate,

            COALESCE(gc.second_place, 0)
                AS get_crafty_second_place,

            COALESCE(gc.third_place, 0)
                AS get_crafty_third_place,

            COALESCE(gc.podium_finishes, 0)
                AS get_crafty_podium_finishes,

            COALESCE(gc.average_placement, 0)
                AS get_crafty_average_placement

        FROM selected_players p

        LEFT JOIN counts c
            ON c.player_id = p.id

        LEFT JOIN wheel_counts wc
            ON wc.player_id = p.id

        LEFT JOIN wheel_selections ws
            ON ws.player_id = p.id

        LEFT JOIN cool_not_cool_presenter_stats cncp
            ON cncp.player_id = p.id

        LEFT JOIN cool_not_cool_voter_stats cncv
            ON cncv.player_id = p.id

        LEFT JOIN betcha_presenter_stats bp
            ON bp.player_id = p.id

        LEFT JOIN betcha_voter_stats bv
            ON bv.player_id = p.id

        LEFT JOIN get_crafty_appearances gca
            ON gca.player_id = p.id

        LEFT JOIN get_crafty_stats gc
            ON gc.player_id = p.id

        ORDER BY p.id
    """)

    with engine.connect() as conn:
        return [
            dict(row)
            for row in conn.execute(sql).mappings()
        ]

def get_latest_video():
    with engine.connect() as conn:
        return conn.execute(
            text("""
                SELECT
                    v.id,
                    v.youtube_video_id,
                    v.title,
                    COALESCE(
                        v.published_at,
                        v.original_published_date
                    ) AS published_at_date
                FROM videos v
                WHERE v.availability_status = 'Public'
                  AND v.channel_id = 1
                ORDER BY
                    published_at_date DESC NULLS LAST,
                    v.id DESC
                LIMIT 1
            """)
        ).mappings().first()


def get_almost_athletes_episodes():
    """Return public Almost Athletes videos with available episode metadata."""

    sql = text("""
        SELECT
            v.id,
            v.title,
            v.youtube_video_id,
            v.published_at,
            v.duration_seconds,
            e.id AS episode_id,
            e.episode_number,
            e.episode_type,

            (
                SELECT COUNT(*)
                FROM almost_athletes_episode_chapters c
                WHERE c.episode_id = e.id
            ) AS chapter_count,

            (
                SELECT COUNT(*)
                FROM almost_athletes_episode_hosts h
                WHERE h.episode_id = e.id
            ) AS host_count,

            (
                SELECT COUNT(*)
                FROM almost_athletes_episode_guests g
                WHERE g.episode_id = e.id
            ) AS guest_count

        FROM videos v

        LEFT JOIN almost_athletes_episodes e
            ON e.video_id = v.id

        WHERE v.channel_id = 2
          AND v.availability_status = 'Public'

        ORDER BY
            v.published_at DESC NULLS LAST,
            v.id DESC
    """)

    with engine.connect() as conn:
        rows = conn.execute(sql).mappings().all()

    return [dict(row) for row in rows]


def get_almost_athletes_segments(video_id: int):
    """Return podcast chapters and their segment classifications."""

    sql = text("""
        SELECT
            c.id,
            c.title,
            c.start_seconds,
            c.end_seconds,
            c.end_seconds - c.start_seconds AS duration_seconds,
            c.description,
            c.verified,
            c.metadata_source,
            s.id AS segment_type_id,
            s.name AS segment_type_name,
            s.slug AS segment_type_slug

        FROM almost_athletes_episodes e

        JOIN almost_athletes_episode_chapters c
            ON c.episode_id = e.id

        LEFT JOIN almost_athletes_segment_types s
            ON s.id = c.segment_type_id

        WHERE e.video_id = :video_id

        ORDER BY c.start_seconds
    """)

    with engine.connect() as conn:
        rows = conn.execute(
            sql,
            {"video_id": video_id}
        ).mappings().all()

    return [dict(row) for row in rows]


def get_almost_athletes_hosts(video_id: int):
    """Return the recorded hosts of an Almost Athletes episode."""

    sql = text("""
        SELECT
            p.id AS player_id,
            p.name,
            p.full_name,
            p.nickname,
            p.slug,
            p.image_url,
            h.verified,
            h.notes

        FROM almost_athletes_episodes e

        JOIN almost_athletes_episode_hosts h
            ON h.episode_id = e.id

        JOIN players p
            ON p.id = h.player_id

        WHERE e.video_id = :video_id

        ORDER BY p.name
    """)

    with engine.connect() as conn:
        rows = conn.execute(
            sql,
            {"video_id": video_id}
        ).mappings().all()

    return [dict(row) for row in rows]
