from sqlalchemy import text

from app.queries import engine


def get_bucket_list_episodes():
    """Return all recorded Bucket List episodes."""
    sql = text("""
        SELECT
            e.id,
            e.video_id,
            e.episode_number,
            e.location,
            v.title,
            v.youtube_video_id,
            v.published_at,
            COUNT(t.id) AS task_count
        FROM bucket_list_episodes e
        JOIN videos v
            ON v.id = e.video_id
        LEFT JOIN bucket_list_tasks t
            ON t.episode_id = e.id
        GROUP BY
            e.id,
            e.video_id,
            e.episode_number,
            e.location,
            v.title,
            v.youtube_video_id,
            v.published_at
        ORDER BY e.episode_number, e.id
    """)

    with engine.connect() as conn:
        rows = conn.execute(sql).mappings().all()

    return [dict(row) for row in rows]


def get_bucket_list_episode(episode_id: int):
    """Return an episode and all its recorded tasks."""
    with engine.connect() as conn:
        episode = conn.execute(
            text("""
                SELECT
                    e.id,
                    e.video_id,
                    e.episode_number,
                    e.location,
                    e.notes,
                    v.title AS video_title,
                    v.youtube_video_id,
                    v.published_at
                FROM bucket_list_episodes e
                JOIN videos v
                    ON v.id = e.video_id
                WHERE e.id = :episode_id
            """),
            {"episode_id": episode_id},
        ).mappings().first()

        if episode is None:
            return None

        tasks = conn.execute(
            text("""
                SELECT
                    id,
                    task_order,
                    task_text,
                    completed,
                    completion_note
                FROM bucket_list_tasks
                WHERE episode_id = :episode_id
                ORDER BY task_order, id
            """),
            {"episode_id": episode_id},
        ).mappings().all()

    return {
        **dict(episode),
        "task_count": len(tasks),
        "tasks": [dict(task) for task in tasks],
    }
