-- RECOUNT_NEEDED has no older equivalent: those closed tasks booked nothing
-- and are removed.
DELETE FROM count_tasks WHERE outcome = 'RECOUNT_NEEDED';
ALTER TABLE count_tasks DROP CONSTRAINT count_tasks_outcome_check;
ALTER TABLE count_tasks ADD CONSTRAINT count_tasks_outcome_check CHECK (outcome IN ('MATCH', 'SHORT', 'OVER'));
ALTER TABLE count_tasks DROP COLUMN level_version;
