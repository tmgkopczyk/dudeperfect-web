BEGIN;
SET LOCAL lock_timeout = '5s';
SET LOCAL search_path = public, pg_catalog;

-- One event per I Spy Ty segment (single round).
CREATE TABLE IF NOT EXISTS overtime_i_spy_ty_events (
    id            serial PRIMARY KEY,
    segment_id    integer NOT NULL UNIQUE REFERENCES overtime_segments(id) ON DELETE CASCADE,
    location      text,
    disguise      text,
    character_id  integer REFERENCES player_characters(id) ON DELETE SET NULL,
    reward        text,
    notes         text
);

-- Ty as the hider plus the seekers.
CREATE TABLE IF NOT EXISTS overtime_i_spy_ty_participants (
    id               serial PRIMARY KEY,
    event_id         integer NOT NULL REFERENCES overtime_i_spy_ty_events(id) ON DELETE CASCADE,
    player_id        integer NOT NULL REFERENCES players(id) ON DELETE CASCADE,
    role             text NOT NULL CHECK (role IN ('hider', 'seeker')),
    found_ty         boolean,
    find_order       integer CHECK (find_order > 0),
    received_reward  boolean NOT NULL DEFAULT false,
    notes            text,
    UNIQUE (event_id, player_id)
);

-- Website read permissions
GRANT SELECT ON
    overtime_i_spy_ty_events,
    overtime_i_spy_ty_participants
TO web_reader;

-- Verification
DO $verify$
BEGIN
    IF NOT has_table_privilege('web_reader', 'public.overtime_i_spy_ty_events', 'SELECT')
       OR NOT has_table_privilege('web_reader', 'public.overtime_i_spy_ty_participants', 'SELECT')
    THEN
        RAISE EXCEPTION 'Website read permissions missing';
    END IF;

    RAISE NOTICE 'PASS: I Spy Ty schema and permissions validated';
END;
$verify$;

COMMIT;
