BEGIN;

SET LOCAL lock_timeout = '5s';

CREATE OR REPLACE FUNCTION public.merge_almost_athletes_episode(
    p_episode jsonb
)
RETURNS jsonb
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = public, pg_catalog
AS $function$

DECLARE
    v_channel_id integer;
    v_video_id integer;
    v_episode_id integer;
    v_segment_type_id integer;
    v_duration integer;

    v_chapter jsonb;
    v_participant jsonb;

    v_chapters_written integer := 0;
    v_hosts_inserted integer := 0;
    v_guests_inserted integer := 0;
    v_segments_inserted integer := 0;

    v_affected integer;

BEGIN

    -- =========================================
    -- 1. Validate incoming metadata
    -- =========================================

    IF p_episode #>> '{validation,can_ingest}'
        IS DISTINCT FROM 'true'
    THEN
        RAISE EXCEPTION
            'Podcast metadata has not passed validation';
    END IF;

    IF p_episode->>'youtube_channel_id'
        IS DISTINCT FROM 'UCJrWyyCRROi8NlQ6Xd9dx5Q'
    THEN
        RAISE EXCEPTION
            'Incorrect YouTube channel';
    END IF;

    IF p_episode->>'privacy_status'
        IS DISTINCT FROM 'public'
        OR p_episode->>'live_broadcast_content'
        IS DISTINCT FROM 'none'
    THEN
        RAISE EXCEPTION
            'Video is not eligible for ingestion';
    END IF;

    IF COALESCE(p_episode->>'youtube_video_id', '')
        !~ '^[A-Za-z0-9_-]{11}$'
    THEN
        RAISE EXCEPTION
            'Invalid YouTube video ID';
    END IF;

    IF NULLIF(BTRIM(p_episode->>'title'), '') IS NULL THEN
        RAISE EXCEPTION 'Missing video title';
    END IF;

    v_duration :=
        (p_episode->>'duration_seconds')::integer;

    IF v_duration IS NULL OR v_duration <= 0 THEN
        RAISE EXCEPTION 'Invalid video duration';
    END IF;

    -- =========================================
    -- 2. Resolve registered channel
    -- =========================================

    SELECT id
    INTO v_channel_id
    FROM youtube_channels
    WHERE youtube_channel_id =
        p_episode->>'youtube_channel_id'
      AND is_active = true;

    IF v_channel_id IS NULL THEN
        RAISE EXCEPTION
            'Almost Athletes channel not registered or inactive';
    END IF;

    -- =========================================
    -- 3. Insert or update video
    -- =========================================

    INSERT INTO videos AS existing (
        youtube_video_id,
        title,
        published_at,
        availability_status,
        metadata_source,
        channel_id,
        description,
        duration_seconds
    )
    VALUES (
        p_episode->>'youtube_video_id',
        p_episode->>'title',
        (p_episode->>'published_at')::timestamptz,
        'Public',
        'youtube_api',
        v_channel_id,
        p_episode->>'description',
        v_duration
    )

    ON CONFLICT (youtube_video_id)
    DO UPDATE SET
        title = EXCLUDED.title,
        published_at = EXCLUDED.published_at,
        availability_status = 'Public',
        description = COALESCE(
            NULLIF(EXCLUDED.description, ''),
            existing.description
        ),
        duration_seconds = EXCLUDED.duration_seconds

    WHERE existing.channel_id = v_channel_id

    RETURNING id INTO v_video_id;

    IF v_video_id IS NULL THEN
        RAISE EXCEPTION
            'Existing video belongs to another channel';
    END IF;

    -- =========================================
    -- 4. Ensure podcast episode exists
    -- =========================================

    INSERT INTO almost_athletes_episodes (
        video_id
    )
    VALUES (
        v_video_id
    )
    ON CONFLICT (video_id)
    DO NOTHING;

    SELECT id
    INTO STRICT v_episode_id
    FROM almost_athletes_episodes
    WHERE video_id = v_video_id;

    -- =========================================
    -- 5. Process episode chapters
    -- =========================================

    FOR v_chapter IN

        SELECT value
        FROM jsonb_array_elements(
            COALESCE(
                p_episode->'chapters',
                '[]'::jsonb
            )
        )

    LOOP

        v_segment_type_id := NULL;

        -- Resolve or create segment type.

        IF NULLIF(
            v_chapter->>'segment_type_slug',
            ''
        ) IS NOT NULL THEN

            INSERT INTO almost_athletes_segment_types (
                name,
                slug
            )
            VALUES (
                v_chapter->>'segment_type_name',
                v_chapter->>'segment_type_slug'
            )
            ON CONFLICT (slug)
            DO NOTHING;

            GET DIAGNOSTICS v_affected = ROW_COUNT;

            v_segments_inserted :=
                v_segments_inserted + v_affected;

            SELECT id
            INTO STRICT v_segment_type_id
            FROM almost_athletes_segment_types
            WHERE slug =
                v_chapter->>'segment_type_slug';

        END IF;

        -- Insert or update automatically imported chapters.

        INSERT INTO almost_athletes_episode_chapters AS existing (
            episode_id,
            segment_type_id,
            title,
            start_seconds,
            end_seconds,
            metadata_source,
            verified
        )
        VALUES (
            v_episode_id,
            v_segment_type_id,
            v_chapter->>'title',
            (v_chapter->>'start_seconds')::integer,
            (v_chapter->>'end_seconds')::integer,
            'youtube_description',
            false
        )

        ON CONFLICT (episode_id, start_seconds)

        DO UPDATE SET
            title = EXCLUDED.title,
            end_seconds = EXCLUDED.end_seconds,
            segment_type_id = COALESCE(
                EXCLUDED.segment_type_id,
                existing.segment_type_id
            )

        WHERE existing.verified = false
          AND existing.metadata_source = 'youtube_description'
          AND (
              existing.title,
              existing.end_seconds,
              existing.segment_type_id
          ) IS DISTINCT FROM (
              EXCLUDED.title,
              EXCLUDED.end_seconds,
              COALESCE(
                  EXCLUDED.segment_type_id,
                  existing.segment_type_id
              )
          );

        GET DIAGNOSTICS v_affected = ROW_COUNT;

        v_chapters_written :=
            v_chapters_written + v_affected;

    END LOOP;

    -- =========================================
    -- 6. Associate resolved hosts
    -- =========================================

    FOR v_participant IN

        SELECT value
        FROM jsonb_array_elements(
            COALESCE(
                p_episode->'resolved_hosts',
                '[]'::jsonb
            )
        )

    LOOP

        IF v_participant->>'resolution_status'
            IS DISTINCT FROM 'resolved'
        THEN
            RAISE EXCEPTION
                'Unresolved host passed to merge';
        END IF;

        INSERT INTO almost_athletes_episode_hosts (
            episode_id,
            player_id,
            verified
        )
        VALUES (
            v_episode_id,
            (v_participant->>'player_id')::integer,
            false
        )
        ON CONFLICT (episode_id, player_id)
        DO NOTHING;

        GET DIAGNOSTICS v_affected = ROW_COUNT;

        v_hosts_inserted :=
            v_hosts_inserted + v_affected;

    END LOOP;

    -- =========================================
    -- 7. Associate resolved guests
    -- =========================================

    FOR v_participant IN

        SELECT value
        FROM jsonb_array_elements(
            COALESCE(
                p_episode->'resolved_guests',
                '[]'::jsonb
            )
        )

    LOOP

        IF v_participant->>'resolution_status'
            IS DISTINCT FROM 'resolved'
        THEN
            RAISE EXCEPTION
                'Unresolved guest passed to merge';
        END IF;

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
        ON CONFLICT (episode_id, player_id)
        DO NOTHING;

        GET DIAGNOSTICS v_affected = ROW_COUNT;

        v_guests_inserted :=
            v_guests_inserted + v_affected;

    END LOOP;

    -- =========================================
    -- 8. Return ingestion results
    -- =========================================

    RETURN jsonb_build_object(

        'status', 'success',

        'video_id', v_video_id,

        'episode_id', v_episode_id,

        'youtube_video_id',
            p_episode->>'youtube_video_id',

        'title',
            p_episode->>'title',

        'segment_types_inserted',
            v_segments_inserted,

        'chapters_written',
            v_chapters_written,

        'hosts_inserted',
            v_hosts_inserted,

        'guests_inserted',
            v_guests_inserted,

        'requires_review',
            COALESCE(
                (p_episode->>'requires_review')::boolean,
                false
            ),

        'review_reasons',
            COALESCE(
                p_episode->'review_reasons',
                '[]'::jsonb
            ),

        'new_player_candidates',
            COALESCE(
                p_episode->'new_player_candidates',
                '[]'::jsonb
            ),

        'ambiguous_player_candidates',
            COALESCE(
                p_episode->'ambiguous_player_candidates',
                '[]'::jsonb
            ),

        'unresolved_participant_candidates',
            COALESCE(
                p_episode->'unresolved_participant_candidates',
                '[]'::jsonb
            )
    );

END;

$function$;

REVOKE EXECUTE ON FUNCTION
    public.merge_almost_athletes_episode(jsonb)
FROM PUBLIC;

COMMIT;
