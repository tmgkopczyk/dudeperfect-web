BEGIN;

DO $migration$
DECLARE
    v_definition text;

    v_old_source text :=
        'p_episode->''resolved_guests'',';

    v_new_source text := $source$
CASE
    WHEN EXISTS (
        SELECT 1
        FROM almost_athletes_episodes
        WHERE id = v_episode_id
          AND guests_reviewed
    )
    THEN '[]'::jsonb
    ELSE p_episode->'resolved_guests'
END,
$source$;

    v_old_insert text := $old$
        INSERT INTO almost_athletes_episode_guests (
            episode_id,
            player_id,
            verified
        )
        VALUES (
            v_episode_id,
            (v_participant->>'player_id')::integer,
            false
        )
$old$;

    v_new_insert text := $new$
        INSERT INTO almost_athletes_episode_guests (
            episode_id,
            player_id,
            verified,
            metadata_source
        )
        SELECT
            v_episode_id,
            (v_participant->>'player_id')::integer,
            false,
            'automated_ingestion'
        WHERE NOT EXISTS (
            SELECT 1
            FROM almost_athletes_episode_hosts h
            WHERE h.episode_id = v_episode_id
              AND h.player_id =
                  (v_participant->>'player_id')::integer
        )
        AND NOT EXISTS (
            SELECT 1
            FROM almost_athletes_episode_contributors c
            WHERE c.episode_id = v_episode_id
              AND c.player_id =
                  (v_participant->>'player_id')::integer
        )
$new$;

BEGIN
    SELECT pg_get_functiondef(
        'public.merge_almost_athletes_episode(jsonb)'
        ::regprocedure
    )
    INTO v_definition;

    IF strpos(v_definition, v_new_source) > 0
       AND strpos(v_definition, v_new_insert) > 0
    THEN
        RAISE NOTICE
            'Migration 008 already applied';
        RETURN;
    END IF;

    IF strpos(v_definition, v_old_source) = 0 THEN
        RAISE EXCEPTION
            'Expected guest source expression not found';
    END IF;

    IF strpos(v_definition, v_old_insert) = 0 THEN
        RAISE EXCEPTION
            'Expected guest insertion block not found';
    END IF;

    v_definition := replace(
        v_definition,
        v_old_source,
        v_new_source
    );

    v_definition := replace(
        v_definition,
        v_old_insert,
        v_new_insert
    );

    EXECUTE v_definition;

    RAISE NOTICE
        'PASS: Guest ingestion protection installed';

END;
$migration$;

\echo '=== VERIFY FUNCTION PROTECTION ==='

DO $verify$
DECLARE
    v_definition text;
BEGIN
    SELECT pg_get_functiondef(
        'public.merge_almost_athletes_episode(jsonb)'
        ::regprocedure
    )
    INTO v_definition;

    IF strpos(v_definition, 'guests_reviewed') = 0
       OR strpos(v_definition,
           'almost_athletes_episode_contributors c') = 0
       OR strpos(v_definition,
           'almost_athletes_episode_hosts h') = 0
       OR strpos(v_definition, 'automated_ingestion') = 0
       OR strpos(v_definition, 'hosts_reviewed') = 0
    THEN
        RAISE EXCEPTION
            'Participant protection verification failed';
    END IF;

    RAISE NOTICE
        'PASS: Host and guest protections present';
END;
$verify$;

COMMIT;
