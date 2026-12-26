# 2. Exactly once, without trusting any part to do it for us

**Problem.** Kafka may deliver a message twice. Spark may run a batch twice after a crash. A batch writes
to several tables, and Delta has no transaction across tables, so a crash can leave the first table
written and the second not.

**Decision.** Do not try to prevent a second run. Make it harmless.

- A claim version is identified by `(claim_id, claim_version)`.
- The current claim changes only if the new version number is higher.
- Appends carry the batch number, which Delta remembers per writer.

**The trap.** Suppose the batch stored version 2 in `claim_versions` and died before updating `claims`.
When it runs again, version 2 looks like a repeat. If repeats are skipped, the correction is lost for good
and nothing reports an error. So a message counts as a repeat only if the stored copy came from a
*different* place in the Kafka log. The same place means: this is my own unfinished work.

**A second trap.** Delta remembers the last batch number per writer. If a checkpoint is deleted, the stream
starts again at batch 0, and Delta would skip everything as "already written". The writer's name
therefore contains the id of the streaming query, which is new when the checkpoint is new.

**Checked by** `tests/test_crash.py`, which kills the batch before each of its writes in turn, and
`test_losing_a_checkpoint_changes_nothing`.
