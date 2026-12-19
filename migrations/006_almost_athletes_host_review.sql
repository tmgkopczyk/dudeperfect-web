BEGIN;

-- =========================================
-- 1. Episode-level review tracking
-- =========================================

ALTER TABLE almost_athletes_episodes
    ADD COLUMN IF NOT EXISTS hosts_reviewed
        boolean NOT NULL DEFAULT false,
    ADD COLUMN IF NOT EXISTS hosts_reviewed_at
        timestamptz;

COMMENT ON COLUMN almost_athletes_episodes.hosts_reviewed IS
    'Whether the complete opening host lineup has been manually reviewed';

COMMENT ON TABLE almost_athletes_episode_hosts IS
    'Opening host assignments for Almost Athletes episodes';

-- =========================================
-- 2. Protect reviewed lineups during ingestion
-- =========================================

DO $migration$
DECLARE
    old_definition text;
    new_definition text;
    old_fragment text;
    new_fragment text;
BEGIN
    SELECT pg_get_functiondef(
        'public.merge_almost_athletes_episode(jsonb)'::regprocedure
    )
    INTO old_definition;

    old_fragment := $old$
                p_episode->'resolved_hosts',
$old$;

    new_fragment := $new$
                CASE
                    WHEN EXISTS (
                        SELECT 1
                        FROM almost_athletes_episodes
                        WHERE id = v_episode_id
                          AND hosts_reviewed
                    )
                    THEN '[]'::jsonb
                    ELSE p_episode->'resolved_hosts'
                END,
$new$;

    IF POSITION(new_fragment IN old_definition) > 0 THEN
        RAISE NOTICE 'Ingestion protection already installed';
    ELSE
        IF POSITION(old_fragment IN old_definition) = 0 THEN
            RAISE EXCEPTION
                'Expected ingestion function fragment not found';
        END IF;

        new_definition := REPLACE(
            old_definition,
            old_fragment,
            new_fragment
        );

        EXECUTE new_definition;

        RAISE NOTICE 'Ingestion protection installed';
    END IF;
END;
$migration$;

-- =========================================
-- 3. Stage manually reviewed opening hosts
-- =========================================

CREATE TEMP TABLE reviewed_opening_hosts (
    video_id integer PRIMARY KEY,
    player_ids integer[] NOT NULL
) ON COMMIT DROP;

INSERT INTO reviewed_opening_hosts VALUES
    (742, ARRAY[5, 7, 1]),
    (743, ARRAY[5, 7, 1]),
    (744, ARRAY[5, 7, 4]),
    (745, ARRAY[5, 7]),
    (746, ARRAY[5, 7, 4]),
    (747, ARRAY[5, 7, 1]),
    (748, ARRAY[5, 7, 4]),
    (749, ARRAY[5, 7]),
    (750, ARRAY[5, 7, 1]),
    (751, ARRAY[5, 7, 4]),
    (752, ARRAY[5, 7, 1]),
    (753, ARRAY[5, 7]),
    (754, ARRAY[5, 7, 4]),
    (755, ARRAY[5, 7, 1]);

-- =========================================
-- 4. Validate expected database identities
-- =========================================

DO $validation$
BEGIN
    IF (
        SELECT COUNT(*)
        FROM reviewed_opening_hosts r
        JOIN videos v ON v.id = r.video_id
        JOIN almost_athletes_episodes e
            ON e.video_id = v.id
        WHERE v.channel_id = 2
    ) <> 14 THEN
        RAISE EXCEPTION 'Expected 14 Almost Athletes episodes';
    END IF;

    IF (
        SELECT COUNT(*)
        FROM players
        WHERE (id, name) IN (
            (1, 'Tyler'),
            (4, 'Cody'),
            (5, 'Garrett'),
            (7, 'Sparky')
        )
    ) <> 4 THEN
        RAISE EXCEPTION 'Player identity validation failed';
    END IF;

    IF (
        SELECT SUM(cardinality(player_ids))
        FROM reviewed_opening_hosts
    ) <> 39 THEN
        RAISE EXCEPTION 'Expected 39 host assignments';
    END IF;
END;
$validation$;

-- Serialize with ingestion updates to these videos.

SELECT v.id
FROM videos v
JOIN reviewed_opening_hosts r ON r.video_id = v.id
ORDER BY v.id
FOR UPDATE OF v;

-- =========================================
-- 5. Remove incorrect opening assignments
-- =========================================

DELETE FROM almost_athletes_episode_hosts h
USING almost_athletes_episodes e,
      reviewed_opening_hosts r
WHERE h.episode_id = e.id
  AND e.video_id = r.video_id
  AND NOT (h.player_id = ANY(r.player_ids));

-- =========================================
-- 6. Insert and verify correct opening hosts
-- =========================================

INSERT INTO almost_athletes_episode_hosts (
    episode_id,
    player_id,
    verified,
    notes
)
SELECT
    e.id,
    p.player_id,
    true,
    'Manually reviewed opening host lineup'
FROM reviewed_opening_hosts r
JOIN almost_athletes_episodes e
    ON e.video_id = r.video_id
CROSS JOIN LATERAL
    UNNEST(r.player_ids) AS p(player_id)
ON CONFLICT (episode_id, player_id)
DO UPDATE SET
    verified = true,
    notes = EXCLUDED.notes;

-- =========================================
-- 7. Mark complete opening lineups reviewed
-- =========================================

UPDATE almost_athletes_episodes e
SET
    hosts_reviewed = true,
    hosts_reviewed_at = COALESCE(
        hosts_reviewed_at,
        CURRENT_TIMESTAMP
    )
FROM reviewed_opening_hosts r
WHERE e.video_id = r.video_id;

-- =========================================
-- 8. Verify results before committing
-- =========================================

DO $verification$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM reviewed_opening_hosts r
        JOIN almost_athletes_episodes e
            ON e.video_id = r.video_id
        WHERE NOT e.hosts_reviewed
           OR ARRAY(
                SELECT h.player_id
                FROM almost_athletes_episode_hosts h
                WHERE h.episode_id = e.id
                  AND h.verified
                ORDER BY h.player_id
           ) IS DISTINCT FROM ARRAY(
                SELECT UNNEST(r.player_ids)
                ORDER BY 1
           )
           OR EXISTS (
                SELECT 1
                FROM almost_athletes_episode_hosts h
                WHERE h.episode_id = e.id
                  AND NOT h.verified
           )
    ) THEN
        RAISE EXCEPTION 'Opening host verification failed';
    END IF;

    RAISE NOTICE 'PASS: 14 reviewed lineups, 39 verified hosts';
END;
$verification$;

SELECT
    v.id AS video_id,
    e.hosts_reviewed,
    STRING_AGG(p.name, ', ' ORDER BY p.name) AS opening_hosts
FROM reviewed_opening_hosts r
JOIN videos v ON v.id = r.video_id
JOIN almost_athletes_episodes e ON e.video_id = v.id
JOIN almost_athletes_episode_hosts h ON h.episode_id = e.id
JOIN players p ON p.id = h.player_id
GROUP BY v.id, e.hosts_reviewed
ORDER BY v.id;

COMMIT;
