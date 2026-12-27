-- Count tasks, count policies and the cadence memory (ADR 0063). Additive:
-- three new tables, nothing existing is altered.
CREATE TABLE count_tasks (
    id         TEXT        PRIMARY KEY,
    site_id    TEXT        NOT NULL,
    bin_id     TEXT        NOT NULL,
    sku        TEXT,
    reason     TEXT        NOT NULL,
    due_at     TIMESTAMPTZ NOT NULL,
    blind      BOOLEAN     NOT NULL,
    state      TEXT        NOT NULL CHECK (state IN ('OPEN', 'COMPLETED')),
    outcome    TEXT        CHECK (outcome IN ('MATCH', 'SHORT', 'OVER')),
    raised_at  TIMESTAMPTZ NOT NULL,
    closed_at  TIMESTAMPTZ,
    version    INTEGER     NOT NULL DEFAULT 1 CHECK (version >= 1),
    CONSTRAINT count_tasks_closed_has_outcome CHECK (
        (state = 'OPEN') = (outcome IS NULL) AND (state = 'OPEN') = (closed_at IS NULL)
    )
);

-- At most one OPEN task per bin: a second trigger appends nothing.
CREATE UNIQUE INDEX uq_count_tasks_open_bin ON count_tasks (bin_id) WHERE state = 'OPEN';
CREATE INDEX idx_count_tasks_list ON count_tasks (raised_at, id);
CREATE INDEX idx_count_tasks_bin ON count_tasks (bin_id, raised_at, id);
CREATE INDEX idx_count_tasks_site_state ON count_tasks (site_id, state, raised_at, id);

CREATE TABLE count_policies (
    site_id                  TEXT        PRIMARY KEY,
    low_after_pick_threshold INTEGER     CHECK (low_after_pick_threshold >= 0),
    overage_recount          BOOLEAN     NOT NULL,
    observation_recount      BOOLEAN     NOT NULL,
    cadence_interval_hours   INTEGER     NOT NULL CHECK (cadence_interval_hours >= 0),
    due_within_minutes       INTEGER     NOT NULL CHECK (due_within_minutes >= 1),
    blind                    BOOLEAN     NOT NULL,
    updated_at               TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE count_bin_history (
    bin_id     TEXT        PRIMARY KEY,
    counted_at TIMESTAMPTZ NOT NULL
);
