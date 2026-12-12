-- ADR 0056: the bin level resync pages over (bin_id, sku, COALESCE(owner_ref, ''))
-- with a row comparison against the last pair of the previous page. This index
-- matches that key, so each page is an index range scan from the cursor instead
-- of a full scan and aggregate of stock_units.
CREATE INDEX IF NOT EXISTS idx_stock_units_level_pair
    ON stock_units (bin_id, sku, (COALESCE(owner_ref, '')));
