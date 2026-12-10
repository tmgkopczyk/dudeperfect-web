BEGIN;

ALTER TABLE battles
ADD COLUMN IF NOT EXISTS winner_status
    TEXT NOT NULL DEFAULT 'unknown';

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'battles_winner_status_check'
          AND conrelid = 'public.battles'::regclass
    ) THEN
        ALTER TABLE battles
        ADD CONSTRAINT battles_winner_status_check
        CHECK (
            winner_status IN (
                'unknown',
                'declared',
                'no_overall_winner',
                'tie',
                'cancelled'
            )
        );
    END IF;
END $$;

UPDATE battles
SET winner_status = CASE
    WHEN winner = 'Tyler & Cory (Tie)' THEN 'tie'
    WHEN NULLIF(BTRIM(winner), '') IS NOT NULL THEN 'declared'
    ELSE 'unknown'
END
WHERE winner_status = 'unknown';

UPDATE battles b
SET winner_status = 'no_overall_winner'
FROM videos v
WHERE v.id = b.video_id
  AND v.youtube_video_id = 'iKB8StO052g'
  AND b.winner_status = 'unknown'
  AND NULLIF(BTRIM(b.winner), '') IS NULL;

COMMENT ON COLUMN battles.winner_status IS
'Classification of the overall battle outcome, distinguishing unknown results from battles without an overall winner.';

COMMIT;
