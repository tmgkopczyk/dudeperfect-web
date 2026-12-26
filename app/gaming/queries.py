from sqlalchemy import text
from app.db import engine


CHANNEL_ID = 3


def get_gaming_stats():
    """Return summary statistics for public Gaming videos."""

    sql = text("""
        SELECT
            COUNT(*) AS video_count,
            MIN(published_at) AS first_published_at,
            MAX(published_at) AS latest_published_at,
            COALESCE(SUM(duration_seconds), 0)
                AS total_duration_seconds
        FROM videos
        WHERE channel_id = :channel_id
          AND availability_status = 'Public'
    """)

    with engine.connect() as conn:
        row = conn.execute(
            sql,
            {"channel_id": CHANNEL_ID}
        ).mappings().one()

    return dict(row)


def get_gaming_videos(
    limit: int | None = 50,
    offset: int = 0,
    q: str | None = None,
    game: str | None = None,
):
    """Return public Gaming videos in publication order."""

    sql = text("""
        SELECT
            v.id,
            v.youtube_video_id,
            v.title,
            v.published_at,
            v.duration_seconds,
            ARRAY(
                SELECT g.title
                FROM video_games vg
                JOIN games g ON g.id = vg.game_id
                WHERE vg.video_id = v.id
                ORDER BY g.title
            ) AS labels
        FROM videos v
        WHERE v.channel_id = :channel_id
          AND v.availability_status = 'Public'
          AND (
              CAST(:q AS text) IS NULL
              OR v.title ILIKE '%' || :q || '%'
          )
          AND (
              CAST(:game AS text) IS NULL
              OR EXISTS (
                  SELECT 1
                  FROM video_games vg
                  JOIN games g ON g.id = vg.game_id
                  WHERE vg.video_id = v.id
                    AND g.slug = :game
              )
          )
        ORDER BY
            v.published_at DESC NULLS LAST,
            v.id DESC
        LIMIT :limit
        OFFSET :offset
    """)

    with engine.connect() as conn:
        rows = conn.execute(
            sql,
            {
                "channel_id": CHANNEL_ID,
                "limit": limit,
                "offset": offset,
                "q": q,
                "game": game,
            }
        ).mappings().all()

    return [dict(row) for row in rows]


def get_gaming_video_count(
    q: str | None = None,
    game: str | None = None,
):
    """Count public Gaming videos matching the search."""

    sql = text("""
        SELECT COUNT(*)
        FROM videos v
        WHERE v.channel_id = :channel_id
          AND v.availability_status = 'Public'
          AND (
              CAST(:q AS text) IS NULL
              OR v.title ILIKE '%' || :q || '%'
          )
          AND (
              CAST(:game AS text) IS NULL
              OR EXISTS (
                  SELECT 1
                  FROM video_games vg
                  JOIN games g ON g.id = vg.game_id
                  WHERE vg.video_id = v.id
                    AND g.slug = :game
              )
          )
    """)

    with engine.connect() as conn:
        return conn.execute(
            sql,
            {
                "channel_id": CHANNEL_ID,
                "q": q,
                "game": game,
            }
        ).scalar_one()


def get_games():
    """Return games with their video count and most recent video."""

    sql = text("""
        SELECT
            g.slug,
            g.title,
            COUNT(*) AS video_count,
            MIN(v.published_at) AS first_played_at,
            MAX(v.published_at) AS last_played_at,
            (
                ARRAY_AGG(
                    v.youtube_video_id
                    ORDER BY v.published_at DESC NULLS LAST, v.id DESC
                )
            )[1] AS latest_youtube_video_id
        FROM games g
        JOIN video_games vg ON vg.game_id = g.id
        JOIN videos v ON v.id = vg.video_id
        WHERE v.channel_id = :channel_id
          AND v.availability_status = 'Public'
        GROUP BY g.id
        ORDER BY g.title
    """)

    with engine.connect() as conn:
        rows = conn.execute(
            sql,
            {"channel_id": CHANNEL_ID}
        ).mappings().all()

    return [dict(row) for row in rows]


def get_games_for_video(video_id: int):
    sql = text("""
        SELECT g.slug, g.title
        FROM video_games vg
        JOIN games g ON g.id = vg.game_id
        WHERE vg.video_id = :video_id
        ORDER BY g.title
    """)

    with engine.connect() as conn:
        rows = conn.execute(sql, {"video_id": video_id}).mappings().all()

    return [dict(row) for row in rows]
