# Real-time claims lakehouse

[![tests](https://github.com/rubyk24/realtime-claims-lakehouse/actions/workflows/tests.yml/badge.svg)](https://github.com/rubyk24/realtime-claims-lakehouse/actions/workflows/tests.yml)

A streaming pipeline for health insurance claims, built with **Kafka, Spark Structured Streaming and Delta Lake**. Claims reach a payer twice, too early, broken, or corrected months later. This project turns that stream into tables that are right, and raises a fraud alert within seconds that says why, and that closes itself when the claim is corrected.

**[See the results of a live run →](https://rubyk24.github.io/realtime-claims-lakehouse/)**

[![Results page: 23,477 messy events in, 20,219 correct claims out](docs/results.png)](https://rubyk24.github.io/realtime-claims-lakehouse/)

## What makes it hard

| What happens | What a simple pipeline does | What this one does |
|---|---|---|
| A correction overtakes the claim it corrects | The old version ends up on top | The highest version wins, whatever the order |
| The job dies between two writes | The correction is lost, and nothing reports an error | The batch runs again and ends in exactly the same state |
| A death is reported months after the last claim | The claims looked fine when they came in, so nobody looks again | The member's claims are checked again, and the alert appears |
| A correction moves a claim to another month | The old month keeps its amount forever | Both groups are recounted, using the change feed |
| An old diagnosis code has five possible translations | The first one is taken | All five are kept, and the claim goes to a coder |
| Somebody asks what we knew on the day we paid | Nobody can say | Two time axes: when it was true, and when we were told |

## How it works

```mermaid
flowchart LR
  K1([Kafka<br>claim events]) --> B1[(bronze<br>as received)]
  K2([Kafka<br>member changes]) --> B2[(bronze<br>as received)]
  B1 --> C1{data<br>contract}
  B2 --> C2{data<br>contract}
  C1 -- broken --> Q[(quarantine)]
  C2 -- broken --> Q
  Q -. fixed and sent again .-> K1
  C1 --> S1[(claims<br>every version<br>and the current one)]
  C2 --> S2[(member history<br>two time axes)]
  S1 -- what changed --> F[fraud rules<br>one SQL file each]
  S2 -- what changed --> F
  F --> G1[(alerts<br>open or resolved)]
  S1 -- what changed --> G2[(provider totals)]
  G1 & G2 & S1 & S2 --> V[views by role<br>tokens, no small groups]
```

Every arrow between tables is its own stream with its own checkpoint, so each one can fail, restart or be rebuilt alone.

The rules live in files that people who do not write Python can read: [data contracts](contracts/claims.yml), [fraud rules](src/claimstream/rules) and [who may see what](contracts/privacy.yml).

## Try it

You need [uv](https://docs.astral.sh/uv/) and Java 17, 21 or 25.

```bash
uv sync
uv run claimstream demo                                   # 5,000 invented claims, no Kafka, about a minute
uv run claimstream show alerts                            # the alerts, each with its reason
```

With 50,000 claims from the public CMS files, or with a real Kafka and every stream running at once:

```bash
make real        # downloads 46 MB from cms.gov the first time
make live        # starts Kafka with Docker, or without it if you have no Docker
```

<details>
<summary>More to try</summary>

```bash
# Where did this member live on 1 February 2009? First as we know it today, then as we knew it that day.
# The news of the move came a week later.
uv run claimstream member M000141 --on 2009-02-01
uv run claimstream member M000141 --on 2009-02-01 --known 2009-02-01

# The same table as three different people see it
export CLAIMSTREAM_TOKEN_KEY=any-secret
uv run claimstream show silver.claims --as analyst
uv run claimstream show silver.claims --as investigator
uv run claimstream show silver.claims --as privacy_officer

# Correct an event that was held back, and send it through again
uv run claimstream show quarantine
uv run claimstream fix <quarantine_id> '{"claim": {"paid_amount": 80}}'
```

</details>

## How do I know it is right?

**An answer sheet.** The simulator does not only damage the data. It writes down the truth in plain Python, without Spark: the final version of every claim, every event that must be refused and why, and every fraud it planted. After each run the tables must match it completely. On 50,000 claims from the CMS files that means 58,197 events, 1,987 repeats, 727 broken events and 45 planted frauds, and all of them came out as they should.

**Crashes on purpose.** [`test_crash.py`](tests/test_crash.py) kills a batch before its first write, then before its second, and so on. After a restart every table must be identical to a run that was never interrupted.

**Any order.** The same events are shuffled and cut into different batches. The claims must come out the same.

**Tests that are tested.** [`prove.py`](tests/prove.py) removes nine safeguards from the code, one at a time, and checks that a test notices. The first time, two of them went unnoticed. Those two now have a test of their own.

## Speed

On a laptop (Apple M5, 16 GB), with claims arriving at 60 per second, half of the alerts came within **7.4 seconds** of the event reaching Kafka, and 95% within 9.8. The first version took 19. [How it got faster, and what did not help](docs/performance.md).

| 10 million claims, then 1,000 corrections | The simple way | | This project | |
|---|---|---:|---|---:|
| Store the corrections | rewrite the files they are in | 14.4 s | mark the old rows as deleted | **5.9 s** |
| Update the provider totals | count everything again | 4.2 s | recount the groups that changed | **2.0 s** |
| Update the fraud alerts | check every member again | 24.3 s | check the members who changed | **2.6 s** |

## Decisions

Short notes on the choices that matter, including what they cost:
[rebuild timelines instead of patching them](docs/decisions/1-rebuild-timelines.md) ·
[exactly once](docs/decisions/2-exactly-once.md) ·
[alerts that close themselves](docs/decisions/3-alerts-that-close.md) ·
[do not guess codes](docs/decisions/4-do-not-guess-codes.md)

## Limits

- It runs on one machine. The SQL and the streams are the same on a cluster, but it has not been run on one.
- The rules find patterns that deserve a look. They do not prove fraud, and `COST_OUTLIER` works only for services with a fairly stable price.
- Role-based views protect what people see through them. They do not stop someone who can read the files. In production that belongs in the catalog.
- More than half of the claims in the CMS files have at least one diagnosis code that needs a person. Dropping candidates that do not map back settles very few of them.

## Data

The realistic runs use the [CMS 2008-2010 synthetic public use files](https://www.cms.gov/data-research/statistics-trends-and-reports/medicare-claims-synthetic-public-use-files) (DE-SynPUF, sample 1) and the official ICD-9 to ICD-10 [equivalence mappings](https://www.cms.gov/medicare/coding-billing/icd-10-codes). They contain no real patients. The project downloads them from CMS and does not store them here; `tests/fixtures` holds a few lines of the code map. Everything the pipeline produces has been changed on purpose, so it is not CMS data and says nothing about Medicare.

Code under the [MIT licence](LICENSE).
