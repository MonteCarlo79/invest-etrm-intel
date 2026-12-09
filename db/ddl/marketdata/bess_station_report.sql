CREATE TABLE IF NOT EXISTS marketdata.bess_station_daily_report (
    asset_code          TEXT NOT NULL,
    report_date         DATE NOT NULL,
    charge_mwh          DOUBLE PRECISION,
    discharge_mwh       DOUBLE PRECISION,
    aux_mwh             DOUBLE PRECISION,
    conversion_pct      DOUBLE PRECISION,
    cycles_text         TEXT,
    spread_revenue_yuan DOUBLE PRECISION,
    faults              JSONB,
    source_file         TEXT,
    parsed_at           TIMESTAMPTZ DEFAULT now(),
    PRIMARY KEY (asset_code, report_date)
);
CREATE TABLE IF NOT EXISTS marketdata.bess_station_96 (
    asset_code   TEXT NOT NULL,
    report_date  DATE NOT NULL,
    slot         SMALLINT NOT NULL,
    nominated_mw DOUBLE PRECISION,
    actual_mw    DOUBLE PRECISION,
    node_price   DOUBLE PRECISION,
    PRIMARY KEY (asset_code, report_date, slot)
);
