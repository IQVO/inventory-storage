-- Booking a floor count (ADR 0066). Additive: a nullable column and one more
-- outcome.
ALTER TABLE count_tasks ADD COLUMN level_version BIGINT;
ALTER TABLE count_tasks DROP CONSTRAINT count_tasks_outcome_check;
ALTER TABLE count_tasks ADD CONSTRAINT count_tasks_outcome_check
    CHECK (outcome IN ('MATCH', 'SHORT', 'OVER', 'RECOUNT_NEEDED'));
