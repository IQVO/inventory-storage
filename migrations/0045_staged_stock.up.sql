-- ADR 0058: the staged stock ledger. One row per (sku, owner_ref): the Good
-- units received and not yet stowed. A receipt adds, a stow of received goods
-- draws (floored at zero), a receiving hold moves what is still staged into
-- held stock. '' = fleet-owned. It starts empty: there is no history to
-- backfill it from, so stock received before this migration is not staged and
-- its stow is an overdraw (counted, never refused). quantity is BIGINT: the
-- total of one (sku, owner) is a sum of receipts and may pass the int32 range.
CREATE TABLE staged_stock (
    sku        TEXT        NOT NULL,
    owner_ref  TEXT        NOT NULL DEFAULT '',
    quantity   BIGINT      NOT NULL DEFAULT 0 CHECK (quantity >= 0),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (sku, owner_ref)
);
