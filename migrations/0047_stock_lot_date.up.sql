-- The lot and expiry date of the goods in a stock unit (ADR 0064). Additive:
-- both columns are nullable with no default, so no row is rewritten and every
-- existing row reads as undated. expires_on is a calendar date: no time, no zone.
ALTER TABLE stock_units ADD COLUMN lot TEXT;
ALTER TABLE stock_units ADD COLUMN expires_on DATE;
