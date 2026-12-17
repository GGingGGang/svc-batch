-- Spring Batch 6 requests JOB_INSTANCE_SEQ. Keep the Spring Batch 5 name
-- writable during rolling upgrades and rollbacks. Both resolve to one counter.
CREATE ALGORITHM=MERGE SQL SECURITY INVOKER VIEW batch_meta.BATCH_JOB_INSTANCE_SEQ AS
SELECT ID, UNIQUE_KEY FROM batch_meta.BATCH_JOB_SEQ;
