# 4. Translate old diagnosis codes, but do not guess

**Problem.** The claims use ICD-9. ICD-10 has about five times as many codes, so one old code often has
several possible translations. "High cholesterol" (272.4) can become E78.4 or E78.5.

**The usual way** is to take the first match. The data looks complete, and a part of it is wrong.

**Decision.** Every translation says how it was found: `EXACT`, `CLOSE`, `NARROWED`, `SEVERAL`,
`COMBINATION`, `NO_MATCH` or `UNKNOWN`. Only the first three count as settled. The rest keep all
candidates and mark the claim for a coder.

**What did not work as well as hoped.** Candidates that do not map back to the original code can be
dropped. It sounds strong, but it settles only 90 of the 2,712 unclear codes in the official map. The idea
stayed because it is cheap and correct, not because it solves the problem.

**What the real files showed.** About 2% of the diagnosis codes in the CMS files are not valid ICD-9 codes.
Most are cut short: 780.7 needs one more digit.
