CREATE OR REPLACE VIEW overtime_cool_not_cool_results AS
 SELECT item_id,
    segment_id,
    presenter_id,
    item_name,
    total_votes,
    cool_votes,
    not_cool_votes,
        CASE
            WHEN (cool_votes + not_cool_votes + both_votes) = 0 THEN NULL::text
            WHEN total_votes >= 5 AND cool_votes = total_votes THEN 'super_cool'::text
            WHEN total_votes >= 5 AND not_cool_votes = total_votes THEN 'super_not_cool'::text
            WHEN cool_votes > not_cool_votes THEN 'cool'::text
            WHEN not_cool_votes > cool_votes THEN 'not_cool'::text
            ELSE 'tie'::text
        END AS overall,
    both_votes,
    suspended_votes,
    na_votes
   FROM ( SELECT i.id AS item_id,
            i.segment_id,
            i.presenter_id,
            i.item_name,
            count(v.vote) AS total_votes,
            count(*) FILTER (WHERE v.vote = 'cool'::cool_not_cool_vote) AS cool_votes,
            count(*) FILTER (WHERE v.vote = 'not_cool'::cool_not_cool_vote) AS not_cool_votes,
            count(*) FILTER (WHERE v.vote = 'both'::cool_not_cool_vote) AS both_votes,
            count(*) FILTER (WHERE v.vote = 'suspended'::cool_not_cool_vote) AS suspended_votes,
            count(*) FILTER (WHERE v.vote = 'na'::cool_not_cool_vote) AS na_votes
           FROM overtime_cool_not_cool_items i
             LEFT JOIN overtime_cool_not_cool_item_votes v ON v.item_id = i.id
          GROUP BY i.id) t;

GRANT SELECT ON overtime_cool_not_cool_results TO web_reader;
