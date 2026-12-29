from sqlalchemy import text

from app.db import engine


CHANNEL_ID = 5


def get_trips(video_id: int | None = None):
    """Return public Outdoors videos with where, who and what they caught."""

    sql = text("""
        SELECT
            v.id,
            v.youtube_video_id,
            v.title,
            v.published_at,
            v.duration_seconds,
            e.activity,

            COALESCE((
                SELECT jsonb_agg(
                    jsonb_build_object(
                        'name', l.name,
                        'flag', c.flag_emoji,
                        'latitude', l.latitude::float8,
                        'longitude', l.longitude::float8
                    ) ORDER BY l.id
                )
                FROM outdoors_episode_locations l
                LEFT JOIN countries c ON c.id = l.country_id
                WHERE l.episode_id = e.id
            ), '[]'::jsonb) AS places,

            COALESCE((
                SELECT jsonb_agg(
                    jsonb_build_object(
                        'name', COALESCE(pl.full_name, pl.name, p.guest_name),
                        'slug', pl.slug
                    ) ORDER BY p.player_id NULLS LAST, p.id
                )
                FROM outdoors_episode_participants p
                LEFT JOIN players pl ON pl.id = p.player_id
                WHERE p.episode_id = e.id
            ), '[]'::jsonb) AS people,

            COALESCE((
                SELECT jsonb_agg(
                    jsonb_build_object(
                        'name', a.name,
                        'caught', a.caught
                    ) ORDER BY a.id
                )
                FROM outdoors_episode_animals a
                WHERE a.episode_id = e.id
            ), '[]'::jsonb) AS animals

        FROM videos v
        LEFT JOIN outdoors_episodes e ON e.video_id = v.id
        WHERE v.channel_id = :channel_id
          AND (
              v.id = :video_id
              OR (
                  CAST(:video_id AS integer) IS NULL
                  AND v.availability_status = 'Public'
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
                "video_id": video_id,
            }
        ).mappings().all()

    return [
        {**row, "labels": [row["activity"]] if row["activity"] else []}
        for row in rows
    ]


def get_trip(video_id: int):
    trips = get_trips(video_id)
    return trips[0] if trips else None


def group_trips_by_pin(trips: list[dict]):
    """
    Split trips into map pins and trips that can't be mapped yet.

    Trips to the same spot share one pin.
    """
    pins = {}
    unmapped = []

    for trip in trips:
        mapped = False

        for place in trip["places"]:
            latitude = place.get("latitude")
            longitude = place.get("longitude")

            if latitude is None or longitude is None:
                continue

            pin = pins.setdefault(
                (latitude, longitude),
                {
                    "name": place["name"],
                    "latitude": latitude,
                    "longitude": longitude,
                    "trips": [],
                },
            )
            pin["trips"].append(trip)
            mapped = True

        if not mapped:
            unmapped.append(trip)

    return list(pins.values()), unmapped
