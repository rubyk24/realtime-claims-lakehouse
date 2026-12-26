-- rule: DUPLICATE_BILLING
-- severity: HIGH
-- title: The same service was billed more than once
-- A correction replaces its claim and never reaches this rule. Two *different* claim numbers for
-- the same person, provider, day and procedures do.
SELECT
  concat_ws('|', member_id, provider_id, service_from, service_to, procedure_key) AS case_key,
  member_id, provider_id,
  sort_array(collect_set(claim_id)) AS claim_ids,
  service_from AS service_date,
  sum(paid_amount) - max(paid_amount) AS amount_at_risk,
  concat(count(*), ' claims for procedures ', procedure_key, ' on ', service_from,
         ' by the same provider, ', sum(paid_amount), ' paid in total') AS evidence,
  max(published_at) AS triggered_at
FROM claims
WHERE procedure_key <> ''
GROUP BY member_id, provider_id, service_from, service_to, procedure_key
HAVING count(*) > 1
