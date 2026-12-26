# 1. Rebuild a member's timeline instead of patching it

**Problem.** News about members arrives late and in any order. In March we may hear about a move that
happened in January, after we already stored a change from February.

**The usual way** is to close the current row and add a new one. That is right only when changes arrive
in order. A late change needs special cases: split a period, move two end dates, merge equal neighbours.
Each case is easy to get wrong, and the errors are silent: a gap or an overlap in someone's cover.

**Decision.** Every change is kept in `silver.member_changes`. When a batch mentions a member, the whole
timeline of that member is calculated again from their changes, and a `MERGE` applies only the rows that
differ.

**Why it is affordable.** A member has a handful of changes, so rebuilding a few thousand timelines is a
small query. Members who are not in the batch are not read.

**What we get for free.**

- Order does not matter, and running a batch twice changes nothing.
- "What did we know on that day?" is the same calculation with later news left out
  (`members.member_on(..., known_at=...)`).

**The price.** One more table, and a rebuild that would get slow for a key with millions of changes.
Members do not have that. A sensor would.

**Checked by** `test_400_random_members_match_the_definition_on_every_day`.
