-- ADR 0056: the bin level resync pages over (bin_id, sku, COALESCE(owner_ref, ''))
-- with a row comparison against the last pair of the previous page. This index
-- matches that key, so each page is an index range scan from the cursor instead
-- of a full scan and aggregate of stock_units.
--
-- A plain CREATE INDEX (this repo has no non-transactional migrations, so not
-- CONCURRENTLY): the startup migrator holds a SHARE lock on stock_units while
-- it builds, so writes to stock_units wait for the build. Fine at today's
-- table sizes; build it by hand CONCURRENTLY first on a much larger table
-- (IF NOT EXISTS then makes this a no-op).
CREATE INDEX IF NOT EXISTS idx_stock_units_level_pair
    ON stock_units (bin_id, sku, (COALESCE(owner_ref, '')));
