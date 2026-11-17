CREATE TABLE burst_history (
    id                  UUID         PRIMARY KEY,
    wiki                VARCHAR(64)  NOT NULL,
    title               VARCHAR(512) NOT NULL,
    level               VARCHAR(16)  NOT NULL,
    edit_count          BIGINT       NOT NULL,
    human_edit_count    BIGINT       NOT NULL,
    unique_editor_count BIGINT       NOT NULL,
    active_wiki_count   BIGINT       NOT NULL,
    summary_status      VARCHAR(16)  NOT NULL,
    summary_outcome     VARCHAR(32),
    summary             TEXT,
    summary_elapsed_ms  BIGINT,
    summary_attempts    INTEGER      NOT NULL DEFAULT 0,
    detected_at         TIMESTAMPTZ  NOT NULL,
    summarized_at       TIMESTAMPTZ,
    CONSTRAINT ck_burst_history_level
        CHECK (level IN ('LOCAL', 'GLOBAL')),
    CONSTRAINT ck_burst_history_summary_status
        CHECK (summary_status IN ('PENDING', 'PROCESSING', 'COMPLETED', 'FALLBACK')),
    CONSTRAINT ck_burst_history_summary_outcome
        CHECK (summary_outcome IS NULL
            OR summary_outcome IN ('AI', 'STATS_EMPTY', 'STATS_EXHAUSTED', 'STATS_PUBLISH_FAILED'))
);

CREATE INDEX idx_burst_history_detected_at
    ON burst_history (detected_at DESC);

CREATE INDEX idx_burst_history_wiki_title_detected_at
    ON burst_history (wiki, title, detected_at DESC);
