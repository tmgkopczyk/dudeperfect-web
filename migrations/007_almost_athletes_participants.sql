BEGIN;

-- =========================================
-- 1. Episode contributor relationships
-- =========================================

CREATE TABLE almost_athletes_episode_contributors (
    episode_id integer NOT NULL
        REFERENCES almost_athletes_episodes(id)
        ON DELETE CASCADE,

    player_id integer NOT NULL
        REFERENCES players(id),

    appearance_type text
        CHECK (
            appearance_type IN (
                'in_person',
                'remote',
                'prerecorded'
            )
        ),

    verified boolean NOT NULL DEFAULT false,

    metadata_source text,

    notes text,

    PRIMARY KEY (episode_id, player_id)
);

CREATE INDEX idx_aa_contributors_player
    ON almost_athletes_episode_contributors(player_id);

COMMENT ON TABLE almost_athletes_episode_contributors IS
    'Contributors appearing during an Almost Athletes episode';

-- =========================================
-- 2. Chapter participant relationships
-- =========================================

CREATE TABLE almost_athletes_chapter_participants (
    chapter_id integer NOT NULL
        REFERENCES almost_athletes_episode_chapters(id)
        ON DELETE CASCADE,

    player_id integer NOT NULL
        REFERENCES players(id),

    role text NOT NULL DEFAULT 'participant'
        CHECK (
            role IN (
                'host',
                'co_host',
                'guest',
                'contributor',
                'participant'
            )
        ),

    appearance_type text
        CHECK (
            appearance_type IN (
                'in_person',
                'remote',
                'prerecorded'
            )
        ),

    verified boolean NOT NULL DEFAULT false,

    metadata_source text,

    notes text,

    PRIMARY KEY (chapter_id, player_id, role)
);

CREATE INDEX idx_aa_chapter_participants_player
    ON almost_athletes_chapter_participants(player_id);

CREATE INDEX idx_aa_chapter_participants_role
    ON almost_athletes_chapter_participants(role);

COMMENT ON TABLE almost_athletes_chapter_participants IS
    'Participants and their roles within individual podcast chapters';

-- =========================================
-- 3. Episode-level review tracking
-- =========================================

ALTER TABLE almost_athletes_episodes
    ADD COLUMN guests_reviewed
        boolean NOT NULL DEFAULT false,

    ADD COLUMN guests_reviewed_at
        timestamptz,

    ADD COLUMN contributors_reviewed
        boolean NOT NULL DEFAULT false,

    ADD COLUMN contributors_reviewed_at
        timestamptz;

-- =========================================
-- 4. Chapter-level review tracking
-- =========================================

ALTER TABLE almost_athletes_episode_chapters
    ADD COLUMN participants_reviewed
        boolean NOT NULL DEFAULT false,

    ADD COLUMN participants_reviewed_at
        timestamptz;

-- =========================================
-- 5. Metadata provenance
-- =========================================

ALTER TABLE almost_athletes_episode_hosts
    ADD COLUMN metadata_source text;

ALTER TABLE almost_athletes_episode_guests
    ADD COLUMN metadata_source text;

-- =========================================
-- 6. Website read permissions
-- =========================================

GRANT SELECT ON
    almost_athletes_episode_contributors,
    almost_athletes_chapter_participants
TO web_reader;

-- =========================================
-- 7. Verification
-- =========================================

DO $verify$
BEGIN
    IF (
        SELECT COUNT(*)
        FROM pg_tables
        WHERE schemaname = 'public'
          AND tablename IN (
              'almost_athletes_episode_contributors',
              'almost_athletes_chapter_participants'
          )
    ) <> 2 THEN
        RAISE EXCEPTION
            'Participant table creation failed';
    END IF;

    IF NOT has_table_privilege(
        'web_reader',
        'public.almost_athletes_episode_contributors',
        'SELECT'
    ) OR NOT has_table_privilege(
        'web_reader',
        'public.almost_athletes_chapter_participants',
        'SELECT'
    ) THEN
        RAISE EXCEPTION
            'Website read permissions missing';
    END IF;

    RAISE NOTICE
        'PASS: Participant schema and permissions validated';
END;
$verify$;

COMMIT;
