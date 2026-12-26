from sqlalchemy import text

from app.db import engine


CHANNEL_ID = 4

CONTENT_TYPES = {
    "behind_the_scenes": "Behind the scenes",
    "bloopers": "Bloopers",
    "deleted_scenes": "Deleted scenes",
    "compilation": "Compilations",
    "trailer": "Trailers",
}


def _labels(content_types):
    return [
        label
        for key, label in CONTENT_TYPES.items()
        if key in content_types
    ]


def get_plus_videos(content_type: str | None = None):
    """Return public Plus videos, optionally of one type."""

    sql = text("""
        SELECT
            v.id,
            v.youtube_video_id,
            v.title,
            v.published_at,
            v.duration_seconds,
            ARRAY(
                SELECT t.content_type
                FROM video_content_types t
                WHERE t.video_id = v.id
            ) AS content_types
        FROM videos v
        WHERE v.channel_id = :channel_id
          AND v.availability_status = 'Public'
          AND (
              CAST(:content_type AS text) IS NULL
              OR EXISTS (
                  SELECT 1
                  FROM video_content_types t
                  WHERE t.video_id = v.id
                    AND t.content_type = :content_type
              )
          )
        ORDER BY
            v.published_at DESC NULLS LAST,
            v.id DESC
    """)

    with engine.connect() as conn:
        rows = conn.execute(
            sql,
            {
                "channel_id": CHANNEL_ID,
                "content_type": content_type,
            }
        ).mappings().all()

    return [
        {**row, "labels": _labels(row["content_types"])}
        for row in rows
    ]


def get_main_videos(video_id: int):
    """Return the main-channel videos a Plus video belongs to."""

    return _related("r.video_id", "r.related_video_id", video_id)


def get_bonus_videos(video_id: int):
    """Return the Plus videos made for a main-channel video."""

    return _related("r.related_video_id", "r.video_id", video_id)


def _related(from_column: str, to_column: str, video_id: int):
    # Column names come only from the two functions above.
    sql = text(f"""
        SELECT v.id, v.title
        FROM video_relationships r
        JOIN videos v ON v.id = {to_column}
        WHERE {from_column} = :video_id
          AND r.relationship_type = 'bonus_content'
          AND v.availability_status IN ('Public', 'Delisted')
        ORDER BY v.published_at NULLS LAST, v.id
    """)

    with engine.connect() as conn:
        rows = conn.execute(sql, {"video_id": video_id}).mappings().all()

    return [dict(row) for row in rows]


def get_content_type_labels(video_id: int):
    sql = text("""
        SELECT content_type
        FROM video_content_types
        WHERE video_id = :video_id
    """)

    with engine.connect() as conn:
        return _labels(
            conn.execute(sql, {"video_id": video_id}).scalars().all()
        )
