BEGIN;

DO $migration$
DECLARE
    v_battle_id integer;

    v_blindfold integer;
    v_tictac integer;
    v_gundown integer;
    v_distance integer;

    v_player_id integer;
    v_match_id integer;
    v_participant_id integer;

    rec record;
BEGIN
    -- Locate the battle independently of internal IDs.
    SELECT b.id
    INTO STRICT v_battle_id
    FROM battles b
    JOIN videos v ON v.id = b.video_id
    WHERE v.youtube_video_id = 'iKB8StO052g'
    FOR UPDATE OF b;

    RAISE NOTICE 'Updating battle %', v_battle_id;

    -- Refuse to overwrite unexpected overall results.
    IF EXISTS (
        SELECT 1
        FROM battles
        WHERE id = v_battle_id
          AND NULLIF(BTRIM(winner), '') IS NOT NULL
    ) OR EXISTS (
        SELECT 1 FROM battle_results
        WHERE battle_id = v_battle_id
    ) OR EXISTS (
        SELECT 1 FROM battle_teams
        WHERE battle_id = v_battle_id
    ) THEN
        RAISE EXCEPTION
            'Unexpected overall results or teams; manual review required';
    END IF;

    -- Locate the three original rounds.
    SELECT id INTO STRICT v_blindfold
    FROM battle_rounds
    WHERE battle_id = v_battle_id
      AND name = 'Blindfolded Strikeout';

    SELECT id INTO STRICT v_gundown
    FROM battle_rounds
    WHERE battle_id = v_battle_id
      AND name IN ('Gundown Garry', 'Gun Down Gary');

    SELECT id INTO STRICT v_distance
    FROM battle_rounds
    WHERE battle_id = v_battle_id
      AND name = 'Distance Derby';

    SELECT id INTO v_tictac
    FROM battle_rounds
    WHERE battle_id = v_battle_id
      AND name = 'Tic-Tac Show';

    -- Abort if additional or duplicate rounds exist.
    IF (
        SELECT COUNT(*)
        FROM battle_rounds
        WHERE battle_id = v_battle_id
    ) <> (CASE WHEN v_tictac IS NULL THEN 3 ELSE 4 END) THEN
        RAISE EXCEPTION
            'Unexpected round structure; manual review required';
    END IF;

    -- Update battle metadata.
    UPDATE battles
    SET description =
        'The Dudes compete against MLB players Paul Skenes and Gunnar Henderson in four baseball-themed challenges: Blindfolded Strikeout, Tic-Tac Show, Gun Down Gary, and Distance Derby.',
        notes =
        'The video consists of four independent challenges with no declared overall battle winner. Paul Skenes wins the first two challenges, and Gunnar Henderson wins the final two challenges.',
        winner = NULL,
        winner_status = 'no_overall_winner'
    WHERE id = v_battle_id;

    -- Register competitors.
    FOR rec IN
        SELECT *
        FROM (VALUES
            ('Tyler', false),
            ('Cody', false),
            ('Paul Skenes', true),
            ('Gunnar Henderson', true),
            ('Cory', false),
            ('Coby', false)
        ) AS x(player_name, is_guest)
    LOOP
        IF rec.is_guest THEN
            v_player_id :=
                get_or_create_player(rec.player_name);
        ELSE
            SELECT id INTO STRICT v_player_id
            FROM players
            WHERE name = rec.player_name;
        END IF;

        INSERT INTO battle_players (
            battle_id,
            player_id,
            is_guest
        )
        VALUES (
            v_battle_id,
            v_player_id,
            rec.is_guest
        )
        ON CONFLICT (battle_id, player_id)
        DO UPDATE SET
            is_guest = EXCLUDED.is_guest;
    END LOOP;

    -- Move existing rounds in descending order to avoid
    -- violating the unique battle/round-order constraint.
    UPDATE battle_rounds
    SET round_order = 4
    WHERE id = v_distance;

    UPDATE battle_rounds
    SET round_order = 3
    WHERE id = v_gundown;

    UPDATE battle_rounds
    SET round_order = 1,
        description =
            'Paul Skenes attempts to strike out Cody while blindfolded.',
        rules =
            'The pitcher must pitch while blindfolded. Bunting is not allowed.'
    WHERE id = v_blindfold;

    -- Create or update Tic-Tac Show.
    INSERT INTO battle_rounds (
        battle_id,
        round_order,
        name,
        round_type,
        description
    )
    VALUES (
        v_battle_id,
        2,
        'Tic-Tac Show',
        'normal',
        'Tyler competes against Paul Skenes in a baseball-themed game of tic-tac-toe.'
    )
    ON CONFLICT (battle_id, round_order)
    DO UPDATE SET
        name = EXCLUDED.name,
        round_type = EXCLUDED.round_type,
        description = EXCLUDED.description
    RETURNING id INTO v_tictac;

    UPDATE battle_rounds
    SET name = 'Gun Down Gary',
        description =
            'The four competing Dudes and Gunnar Henderson attempt to dunk Garrett by hitting a dunk tank target with a baseball.',
        rules =
            'Competitors throw a baseball toward the dunk tank target. The competitor who successfully hits the target and dunks Garrett wins.'
    WHERE id = v_gundown;

    UPDATE battle_rounds
    SET description =
        'Tyler and Gunnar Henderson compete to hit five different objects as far as possible, with Tyler using a metal bat and Gunnar using a wooden bat.',
        rules =
        'Each competitor hits the same five types of objects. The competitor who hits an object farther wins that individual contest.'
    WHERE id = v_distance;

    -- Record all eleven round participants.
    INSERT INTO battle_round_participants (
        battle_round_id,
        battle_player_id,
        status,
        placement,
        display_order,
        notes
    )
    SELECT
        x.round_id,
        bp.id,
        x.status,
        x.placement,
        x.display_order,
        x.notes
    FROM (VALUES
        (v_blindfold, 'Paul Skenes', 'winner', 1, 1,
            'Struck out Cody while blindfolded.'),
        (v_blindfold, 'Cody', 'runner_up', 2, 2,
            'Struck out by Paul Skenes.'),

        (v_tictac, 'Paul Skenes', 'winner', 1, 1, NULL),
        (v_tictac, 'Tyler', 'runner_up', 2, 2, NULL),

        (v_gundown, 'Gunnar Henderson', 'winner', 1, 1, NULL),
        (v_gundown, 'Tyler', 'finished', NULL, 2, NULL),
        (v_gundown, 'Cory', 'finished', NULL, 3, NULL),
        (v_gundown, 'Coby', 'finished', NULL, 4, NULL),
        (v_gundown, 'Cody', 'finished', NULL, 5, NULL),

        (v_distance, 'Gunnar Henderson', 'winner', 1, 1, NULL),
        (v_distance, 'Tyler', 'runner_up', 2, 2, NULL)
    ) AS x(
        round_id,
        player_name,
        status,
        placement,
        display_order,
        notes
    )
    JOIN players p
        ON p.name = x.player_name
    JOIN battle_players bp
        ON bp.player_id = p.id
       AND bp.battle_id = v_battle_id

    ON CONFLICT (battle_round_id, battle_player_id)
    DO UPDATE SET
        status = EXCLUDED.status,
        placement = EXCLUDED.placement,
        display_order = EXCLUDED.display_order,
        notes = EXCLUDED.notes;

    -- Record Distance Derby bat types.
    FOR rec IN
        SELECT *
        FROM (VALUES
            ('Tyler', 'Metal'),
            ('Gunnar Henderson', 'Wooden')
        ) AS x(player_name, bat_type)
    LOOP
        SELECT rp.id INTO STRICT v_participant_id
        FROM battle_round_participants rp
        JOIN battle_players bp
            ON bp.id = rp.battle_player_id
        JOIN players p ON p.id = bp.player_id
        WHERE rp.battle_round_id = v_distance
          AND p.name = rec.player_name;

        UPDATE battle_round_participant_stats
        SET stat_label = 'Bat Type',
            stat_value = rec.bat_type,
            display_order = 1
        WHERE battle_round_participant_id = v_participant_id
          AND stat_key = 'bat_type'
          AND battle_player_id IS NULL;

        IF NOT FOUND THEN
            INSERT INTO battle_round_participant_stats (
                battle_round_participant_id,
                stat_key,
                stat_label,
                stat_value,
                display_order
            )
            VALUES (
                v_participant_id,
                'bat_type',
                'Bat Type',
                rec.bat_type,
                1
            );
        END IF;
    END LOOP;

    -- Record the five Distance Derby matches.
    FOR rec IN
        SELECT *
        FROM (VALUES
            (1, 'Screaming Rubber Chicken',
                'The chicken must scream for the attempt to count.',
                'Tyler'),
            (2, 'Beach Ball', NULL, 'Gunnar Henderson'),
            (3, 'Donut Hole', NULL, 'Gunnar Henderson'),
            (4, 'Squishy Ball', NULL, 'Gunnar Henderson'),
            (5, 'Golf Ball', NULL, 'Gunnar Henderson')
        ) AS x(match_order, title, notes, winner_name)
    LOOP
        INSERT INTO battle_round_matches (
            battle_round_id,
            match_order,
            title,
            notes
        )
        VALUES (
            v_distance,
            rec.match_order,
            rec.title,
            rec.notes
        )
        ON CONFLICT (battle_round_id, match_order)
        DO UPDATE SET
            title = EXCLUDED.title,
            notes = EXCLUDED.notes
        RETURNING id INTO v_match_id;

        -- Update existing match participants.
        UPDATE battle_round_match_participants mp
        SET status = CASE
                WHEN p.name = rec.winner_name
                THEN 'winner'
                ELSE 'runner_up'
            END,
            placement = CASE
                WHEN p.name = rec.winner_name
                THEN 1
                ELSE 2
            END
        FROM battle_players bp
        JOIN players p ON p.id = bp.player_id
        WHERE mp.battle_round_match_id = v_match_id
          AND mp.battle_player_id = bp.id
          AND bp.battle_id = v_battle_id
          AND p.name IN ('Tyler', 'Gunnar Henderson');

        -- Insert missing match participants.
        INSERT INTO battle_round_match_participants (
            battle_round_match_id,
            battle_player_id,
            placement,
            status
        )
        SELECT
            v_match_id,
            bp.id,
            CASE WHEN p.name = rec.winner_name
                THEN 1 ELSE 2 END,
            CASE WHEN p.name = rec.winner_name
                THEN 'winner' ELSE 'runner_up' END
        FROM battle_players bp
        JOIN players p ON p.id = bp.player_id
        WHERE bp.battle_id = v_battle_id
          AND p.name IN ('Tyler', 'Gunnar Henderson')
          AND NOT EXISTS (
              SELECT 1
              FROM battle_round_match_participants mp
              WHERE mp.battle_round_match_id = v_match_id
                AND mp.battle_player_id = bp.id
          );
    END LOOP;

    -- Validate expected record counts before committing.
    IF (SELECT COUNT(*) FROM battle_players
        WHERE battle_id = v_battle_id) <> 6 THEN
        RAISE EXCEPTION 'Expected six competitors';
    END IF;

    IF (SELECT COUNT(*) FROM battle_rounds
        WHERE battle_id = v_battle_id) <> 4 THEN
        RAISE EXCEPTION 'Expected four rounds';
    END IF;

    IF (
        SELECT COUNT(*)
        FROM battle_round_participants rp
        JOIN battle_rounds r
            ON r.id = rp.battle_round_id
        WHERE r.battle_id = v_battle_id
    ) <> 11 THEN
        RAISE EXCEPTION 'Expected eleven round participants';
    END IF;

    IF (
        SELECT COUNT(*)
        FROM battle_round_participant_stats s
        JOIN battle_round_participants rp
            ON rp.id = s.battle_round_participant_id
        JOIN battle_rounds r
            ON r.id = rp.battle_round_id
        WHERE r.battle_id = v_battle_id
    ) <> 2 THEN
        RAISE EXCEPTION 'Expected two participant statistics';
    END IF;

    IF (
        SELECT COUNT(*)
        FROM battle_round_matches m
        JOIN battle_rounds r
            ON r.id = m.battle_round_id
        WHERE r.battle_id = v_battle_id
    ) <> 5 THEN
        RAISE EXCEPTION 'Expected five matches';
    END IF;

    IF (
        SELECT COUNT(*)
        FROM battle_round_match_participants mp
        JOIN battle_round_matches m
            ON m.id = mp.battle_round_match_id
        JOIN battle_rounds r
            ON r.id = m.battle_round_id
        WHERE r.battle_id = v_battle_id
    ) <> 10 THEN
        RAISE EXCEPTION 'Expected ten match participants';
    END IF;

    RAISE NOTICE 'PASS: Six competitors';
    RAISE NOTICE 'PASS: Four rounds';
    RAISE NOTICE 'PASS: Eleven round participants';
    RAISE NOTICE 'PASS: Two participant statistics';
    RAISE NOTICE 'PASS: Five matches';
    RAISE NOTICE 'PASS: Ten match participants';
    RAISE NOTICE 'PASS: No overall winner';
END;
$migration$;

COMMIT;
