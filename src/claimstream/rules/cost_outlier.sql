-- rule: COST_OUTLIER
-- severity: MEDIUM
-- title: Paid far more than others for the same service
-- Compares on a log scale with the median and the median absolute deviation, because a few
-- huge bills would pull an average and a standard deviation towards themselves and hide.
SELECT
  c.claim_id AS case_key,
  c.member_id, c.provider_id,
  array(c.claim_id) AS claim_ids,
  c.service_from AS service_date,
  c.paid_amount - p.median_paid AS amount_at_risk,
  concat('Paid ', c.paid_amount, ' for ', c.service_group, '; the median of ', p.peers,
         ' similar claims is ', p.median_paid) AS evidence,
  c.published_at AS triggered_at
FROM claims c
JOIN peers p ON p.claim_type = c.claim_type AND p.service_group = c.service_group
WHERE p.peers >= 30
  AND c.paid_amount > 5 * p.median_paid
  AND (ln(c.paid_amount + 1) - p.median_log) / p.spread > 6
