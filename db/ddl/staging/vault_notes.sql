CREATE TABLE IF NOT EXISTS staging.vault_notes (
    path          TEXT PRIMARY KEY,
    doc_id        BIGINT NULL,
    channel       TEXT,
    origin        TEXT,
    sender        TEXT,
    etag          TEXT,
    summary_state TEXT CHECK (summary_state IN ('done','pending')),
    written_at    TIMESTAMPTZ DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_vault_notes_doc_id ON staging.vault_notes (doc_id);
