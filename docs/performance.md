# Speed: what was measured, what helped, what did not

Two different questions, with different answers: how fast is one alert, and does the work stay small when the
tables are large?

Everything below was measured on one laptop (Apple M5, 10 cores, 16 GB) with Spark 4.3 and Delta 4.5.

## How long does an alert take?

Six streams run at once while claims arrive at 60 per second. The delay is counted from the moment Kafka
receives the event to the moment the alert is in the table.

| Version | Half of the alerts within | 95% within |
|---|---:|---:|
| First working version | 19.4&nbsp;s | 26.9&nbsp;s |
| Append where the missing rows are already known, instead of a second `MERGE`; write nothing when there is nothing to write | 16.3&nbsp;s | 20.4&nbsp;s |
| Plan once per batch (adaptive execution off) and shuffle into 2 partitions instead of 8 | 11.0&nbsp;s | 13.5&nbsp;s |
| Rewrite small files instead of marking rows as deleted | **7.4&nbsp;s** | **9.8&nbsp;s** |

Every line was measured with the same number of invented claims. The run on the results page, with claims from the
CMS files, had 7.9 and 10.5 seconds.

**How the problem was found.** Settings were tried first, without effect. Then the running program was sampled,
and the event log was cut up batch by batch. No step was slow. A batch of 300 claims simply started 84 small
Spark jobs, and half of its time passed between jobs, while Spark was planning the next one. Fewer and simpler
plans were the answer, not more processors.

**What did not help**

- Telling Delta not to copy the input of a `MERGE`. It saved nothing, and Delta refuses it when another stream
  is writing, for a good reason.
- Another storage class for the transaction log. No difference.
- A file system add-on for the Mac, where Spark starts a tiny `chmod` program for every file it writes. That
  gave about one second. It was left out, because it helps on no other system.

## Does it hold with ten million claims?

Each task was done in two ways: the simple way, and the way this project does it.

| 10 million claims, then 1,000 corrections | The simple way | | This project | |
|---|---|---:|---|---:|
| Store the corrections | rewrite the files they are in | 14.4&nbsp;s | mark the old rows as deleted | **5.9&nbsp;s** |
| Update the provider totals | count everything again | 4.2&nbsp;s | recount the groups that changed | **2.0&nbsp;s** |
| Update the fraud alerts | check every member again | 24.3&nbsp;s | check the members who changed | **2.6&nbsp;s** |

The table has 175 MB in 5 files, and every number is the middle one of three runs.

- **The size of the files matters more than expected.** At first the 10 million claims were in one file of 186 MB.
  Then a `MERGE` has one file to read, so one processor works and nine wait. With files of 32 MB the same
  corrections took 5.9 seconds instead of 10.0.
- **The gain grows with the table.** With 1 million claims, checking only the members who changed was 4 times
  faster than checking everyone. With 10 million it was 9 times.

The two answers disagree on one point. Marking rows as deleted ("deletion vectors") costs time when tables are
small and saves a lot of it when they are large. So there are two profiles in
[`session.py`](../src/claimstream/session.py): `live` for small batches on small tables, `bulk` for millions of
rows.

Run it yourself with `make scale`.
