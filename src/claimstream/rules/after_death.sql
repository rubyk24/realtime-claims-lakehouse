-- rule: AFTER_DEATH
-- severity: HIGH
-- title: Service dated after the member died
-- News of a death often arrives after the claims do, so this is checked again whenever a
-- member's record changes, not only when a claim comes in.
SELECT
  c.claim_id AS case_key,
  c.member_id, c.provider_id,
  array(c.claim_id) AS claim_ids,
  c.service_from AS service_date,
  c.paid_amount AS amount_at_risk,
  concat('Service on ', c.service_from, ', ', datediff(c.service_from, m.death_date),
         ' days after the recorded death on ', m.death_date) AS evidence,
  greatest(c.published_at, m.published_at) AS triggered_at
FROM claims c
JOIN history m ON m.member_id = c.member_id AND m.is_current
WHERE c.service_from > m.death_date
