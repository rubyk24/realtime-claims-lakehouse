# 3. Alerts must be able to close themselves

**Problem.** A provider bills a visit twice, notices, and cancels one claim. An alert that stays open wastes
an investigator's day, and after a few of those nobody trusts the list.

**Decision.** Alerts are not a log of things that once looked odd. They are a table that must match the
claims as they are now. For every member touched by a batch, all rules run again. New findings are opened,
findings that no longer hold are closed with a time, and nothing is deleted.

**Two consequences.**

- An alert needs an identity that survives small changes. A duplicate is identified by member, provider,
  day and procedures, not by the claim numbers, so a third copy updates the alert instead of opening
  another.
- Claims are not the only trigger. A death is often reported weeks after the last claim, so changes in
  member records start the same check.

**Why one stream for both triggers.** Two streams writing to the same table would collide: Delta refuses a
commit when another writer changed files it had read. The first version of this project had exactly that
problem in its log table, and a test found it.

**Checked by** `test_a_late_death_notice_raises_an_alert_and_a_retraction_closes_it` and
`test_cancelling_a_duplicate_closes_its_alert`.
