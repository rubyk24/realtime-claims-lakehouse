-- rule: NO_COVERAGE
-- severity: MEDIUM
-- title: Paid although the member had no cover at the time
-- Joins to the policy that was in force on the day of service, not to today's policy.
-- Hospital stays are paid from Part A, everything else from Part B.
SELECT
  c.claim_id AS case_key,
  c.member_id, c.provider_id,
  array(c.claim_id) AS claim_ids,
  c.service_from AS service_date,
  c.paid_amount AS amount_at_risk,
  concat('No ', if(c.claim_type = 'INPATIENT', 'Part A', 'Part B'), ' cover on ', c.service_from,
         ' (policy period from ', h.valid_from, ')') AS evidence,
  greatest(c.published_at, h.published_at) AS triggered_at
FROM claims c
JOIN history h
  ON h.member_id = c.member_id AND c.service_from >= h.valid_from AND c.service_from < h.valid_to
WHERE c.paid_amount > 0
  AND if(c.claim_type = 'INPATIENT', h.part_a_months, h.part_b_months) = 0
