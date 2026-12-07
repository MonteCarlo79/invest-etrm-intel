-- Node zone classifier profiles (weekly 'zones' stage of run_weekly_brief).
CREATE TABLE IF NOT EXISTS marketdata.node_zone_profile (
    province    TEXT NOT NULL,
    node_name   TEXT NOT NULL,
    asof_date   DATE NOT NULL,
    window_days INT,
    zone_type   TEXT,
    play        TEXT,
    grade       TEXT,
    signals     JSONB,
    basis       JSONB,
    override    JSONB,
    flags       JSONB,
    PRIMARY KEY (province, node_name, asof_date)
);
