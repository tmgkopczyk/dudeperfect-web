BEGIN;

CREATE TABLE battle_round_team_members (
    battle_round_participant_id INTEGER NOT NULL
        REFERENCES battle_round_participants(id)
        ON DELETE CASCADE,

    battle_player_id INTEGER NOT NULL
        REFERENCES battle_players(id)
        ON DELETE CASCADE,

    PRIMARY KEY (
        battle_round_participant_id,
        battle_player_id
    )
);

-- Validate that the override belongs to a team
-- and that the player belongs to the same battle.

CREATE FUNCTION validate_round_team_member()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM battle_round_participants brp
        JOIN battle_rounds br
            ON br.id = brp.battle_round_id
        JOIN battle_teams bt
            ON bt.id = brp.battle_team_id
        JOIN battle_players bp
            ON bp.id = NEW.battle_player_id
        WHERE brp.id = NEW.battle_round_participant_id
          AND bt.battle_id = br.battle_id
          AND bp.battle_id = br.battle_id
    ) THEN
        RAISE EXCEPTION
            'Invalid round team membership';
    END IF;

    RETURN NEW;
END;
$$;

CREATE TRIGGER validate_round_team_member_trigger
BEFORE INSERT OR UPDATE
ON battle_round_team_members
FOR EACH ROW
EXECUTE FUNCTION validate_round_team_member();


-- Resolve the most recent roster override.
-- Fall back to original membership when none exists.

CREATE VIEW v_battle_round_team_members AS
WITH resolved AS (
    SELECT
        brp.id AS battle_round_participant_id,
        br.battle_id,
        br.id AS battle_round_id,
        br.round_order,
        brp.battle_team_id AS team_id,
        override.participant_id AS override_id
    FROM battle_round_participants brp
    JOIN battle_rounds br
        ON br.id = brp.battle_round_id
    LEFT JOIN LATERAL (
        SELECT previous.id AS participant_id
        FROM battle_round_participants previous
        JOIN battle_rounds previous_round
            ON previous_round.id = previous.battle_round_id
        WHERE previous.battle_team_id = brp.battle_team_id
          AND previous_round.battle_id = br.battle_id
          AND previous_round.round_order <= br.round_order
          AND EXISTS (
              SELECT 1
              FROM battle_round_team_members m
              WHERE m.battle_round_participant_id = previous.id
          )
        ORDER BY previous_round.round_order DESC
        LIMIT 1
    ) override ON TRUE
    WHERE brp.battle_team_id IS NOT NULL
)

SELECT
    r.battle_round_participant_id,
    r.battle_id,
    r.battle_round_id,
    r.round_order,
    r.team_id,
    m.battle_player_id
FROM resolved r
JOIN battle_round_team_members m
    ON m.battle_round_participant_id = r.override_id

UNION ALL

SELECT
    r.battle_round_participant_id,
    r.battle_id,
    r.battle_round_id,
    r.round_order,
    r.team_id,
    m.battle_player_id
FROM resolved r
JOIN battle_team_members m
    ON m.team_id = r.team_id
WHERE r.override_id IS NULL;


-- Resolve each team's last recorded round roster.
-- Teams without round records retain their original roster.

CREATE VIEW v_battle_final_team_members AS
WITH latest AS (
    SELECT DISTINCT ON (team_id)
        team_id,
        battle_round_participant_id
    FROM v_battle_round_team_members
    ORDER BY team_id, round_order DESC
)

SELECT
    m.team_id,
    m.battle_player_id
FROM v_battle_round_team_members m
JOIN latest l
    ON l.battle_round_participant_id =
       m.battle_round_participant_id

UNION ALL

SELECT
    m.team_id,
    m.battle_player_id
FROM battle_team_members m
WHERE NOT EXISTS (
    SELECT 1
    FROM latest l
    WHERE l.team_id = m.team_id
);

COMMIT;
