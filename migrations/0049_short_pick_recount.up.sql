-- The short-pick count trigger (ADR 0067). Additive: a policy stored before it,
-- or saved by a previous release, has the trigger off.
ALTER TABLE count_policies ADD COLUMN short_pick_recount BOOLEAN NOT NULL DEFAULT false;
