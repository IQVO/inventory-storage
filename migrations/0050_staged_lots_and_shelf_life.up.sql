-- The dated parts of the staged stock ledger and the local copy of
-- product-master's shelf-life rules (ADR 0069). staged_stock keeps its key and
-- its total, so a release that does not know these tables keeps working.
CREATE TABLE staged_stock_lots (
    sku        TEXT   NOT NULL,
    owner_ref  TEXT   NOT NULL,
    lot        TEXT   NOT NULL,
    expires_on DATE,
    quantity   BIGINT NOT NULL CHECK (quantity > 0),
    FOREIGN KEY (sku, owner_ref) REFERENCES staged_stock (sku, owner_ref) ON DELETE CASCADE
);

CREATE UNIQUE INDEX staged_stock_lots_key
    ON staged_stock_lots (sku, owner_ref, lot, (COALESCE(expires_on, DATE '0001-01-01')));

CREATE TABLE product_shelf_life (
    sku                   TEXT    PRIMARY KEY,
    date_basis            TEXT    NOT NULL,
    total_shelf_life_days INTEGER NOT NULL DEFAULT 0,
    min_days_at_receipt   INTEGER NOT NULL DEFAULT 0,
    min_days_at_ship      INTEGER NOT NULL DEFAULT 0,
    version               BIGINT  NOT NULL
);
