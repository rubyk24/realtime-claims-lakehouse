-- rule: INPATIENT_ELSEWHERE
-- severity: HIGH
-- title: Outpatient visit while admitted to another hospital
-- Nobody can attend an outpatient department while lying in a bed somewhere else. The first and
-- last day are left out, because a transfer or a same-day admission is normal.
SELECT
  o.claim_id AS case_key,
  o.member_id, o.provider_id,
  sort_array(array_union(array(o.claim_id), collect_set(i.claim_id))) AS claim_ids,
  o.service_from AS service_date,
  o.paid_amount AS amount_at_risk,
  concat('Outpatient visit on ', o.service_from, ' at ', o.provider_id, ', but admitted to ',
         min_by(i.provider_id, i.claim_id), ' from ', min_by(i.service_from, i.claim_id),
         ' to ', min_by(i.service_to, i.claim_id)) AS evidence,
  greatest(o.published_at, max(i.published_at)) AS triggered_at
FROM claims o
JOIN claims i
  ON i.member_id = o.member_id AND i.claim_type = 'INPATIENT' AND i.provider_id <> o.provider_id
 AND o.service_from > i.service_from AND o.service_to < i.service_to
WHERE o.claim_type = 'OUTPATIENT'
GROUP BY o.claim_id, o.member_id, o.provider_id, o.service_from, o.paid_amount, o.published_at
