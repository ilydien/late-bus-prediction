-- Row-level data quality quarantine table for F-08 governance.
-- Apply to the gold database (HAProxy 5434, database wmata).

CREATE TABLE IF NOT EXISTS public.data_quality_quarantine (
    quarantine_id   text PRIMARY KEY,
    run_id          text NOT NULL,
    layer           text NOT NULL,
    dataset         text NOT NULL,
    business_key    text,
    reason          text NOT NULL,
    raw_payload     jsonb NOT NULL,
    quarantined_at  timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_dq_quarantine_checked_at
    ON public.data_quality_quarantine (quarantined_at DESC);

CREATE INDEX IF NOT EXISTS idx_dq_quarantine_dataset_reason
    ON public.data_quality_quarantine (dataset, reason);
