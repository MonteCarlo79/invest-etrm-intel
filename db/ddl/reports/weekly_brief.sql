-- db/ddl/reports/weekly_brief.sql
-- Weekly market & opportunity brief: one row per brief week (Sat-Fri CST,
-- iso_week = ISO week of the Friday, e.g. 2026-W49).
-- Written only by services/option_engine/run_weekly_brief.py (upsert by
-- iso_week; a re-run never clears sent_at). sent_at is set by the Hermes
-- delivery job once the Feishu card is sent.
CREATE SCHEMA IF NOT EXISTS reports;

CREATE TABLE IF NOT EXISTS reports.weekly_brief (
    iso_week      TEXT PRIMARY KEY,
    generated_at  TIMESTAMPTZ,
    week_start    DATE,
    week_end      DATE,
    stages        JSONB,
    content       JSONB,
    sent_at       TIMESTAMPTZ
);
