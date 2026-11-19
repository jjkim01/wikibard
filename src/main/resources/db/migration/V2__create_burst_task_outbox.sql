CREATE TABLE burst_task_outbox (
    id           BIGINT      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    burst_id     UUID,
    wiki         VARCHAR(64),
    title        VARCHAR(512),
    edit_count   BIGINT      NOT NULL,
    stats        TEXT,
    triggered_at BIGINT      NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
