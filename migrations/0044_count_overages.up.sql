-- Cycle-count overage reconciliation (ADR 0057). Additive: one new table,
-- nothing existing is altered. Numbered 0044 because the open bin-level resync
-- change (ADR 0056) takes 0043.
--
-- An overage is a surplus a cycle count found in a bin: more physically present
-- than the records say. It is a claim awaiting a human decision, NOT a
-- stock_units row, so no usable-quantity read can see it. state is OPEN until a
-- decision makes it APPROVED (a unit was booked: stock_unit_id) or REJECTED
-- (nothing booked). sku and owner_ref are NULL while the count carried no
-- per-SKU breakdown; the approval supplies the sku and the row keeps it.
CREATE TABLE count_overages (
    id            TEXT        PRIMARY KEY,
    count_id      TEXT        NOT NULL,
    bin_id        TEXT        NOT NULL,
    sku           TEXT,
    owner_ref     TEXT,
    quantity      INTEGER     NOT NULL CHECK (quantity > 0),
    state         TEXT        NOT NULL CHECK (state IN ('OPEN', 'APPROVED', 'REJECTED')),
    note          TEXT,
    stock_unit_id TEXT,
    detected_at   TIMESTAMPTZ NOT NULL,
    decided_at    TIMESTAMPTZ,
    version       INTEGER     NOT NULL DEFAULT 1 CHECK (version >= 1),
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- A decided overage has always been decided at an instant.
    CONSTRAINT count_overages_decided_has_instant CHECK (state = 'OPEN' OR decided_at IS NOT NULL),
    -- An APPROVED overage booked a unit of a known sku; a REJECTED one booked none.
    CONSTRAINT count_overages_unit_iff_approved CHECK (
        (state = 'APPROVED' AND stock_unit_id IS NOT NULL AND sku IS NOT NULL)
        OR (state <> 'APPROVED' AND stock_unit_id IS NULL)
    )
);

-- The list read: overages still open, oldest first (the keyset order).
CREATE INDEX idx_count_overages_open ON count_overages (detected_at, id) WHERE state = 'OPEN';
CREATE INDEX idx_count_overages_bin ON count_overages (bin_id, detected_at, id);
CREATE INDEX idx_count_overages_count ON count_overages (count_id);
