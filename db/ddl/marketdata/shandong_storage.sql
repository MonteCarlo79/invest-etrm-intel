CREATE TABLE IF NOT EXISTS marketdata.shandong_storage_da_clear_96 (
    asset_code   TEXT NOT NULL,
    trading_day  DATE NOT NULL,
    component    TEXT NOT NULL,
    slot         SMALLINT NOT NULL,
    time_label   TEXT NOT NULL,
    mw           DOUBLE PRECISION,
    mwh          DOUBLE PRECISION,
    price        DOUBLE PRECISION,
    label        TEXT,
    on_off       TEXT,
    source_file  TEXT NOT NULL,
    posted_at    TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (asset_code, trading_day, component, slot)
);
CREATE TABLE IF NOT EXISTS marketdata.shandong_storage_id_plan_96 (
    asset_code    TEXT NOT NULL,
    trading_day   DATE NOT NULL,
    minute_of_day SMALLINT NOT NULL,
    time_label    TEXT NOT NULL,
    plan_mw       DOUBLE PRECISION,
    source_file   TEXT NOT NULL,
    posted_at     TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (asset_code, trading_day, minute_of_day)
);
CREATE TABLE IF NOT EXISTS marketdata.shandong_storage_freq_clear_h (
    asset_code   TEXT NOT NULL,
    trading_day  DATE NOT NULL,
    market       TEXT NOT NULL,
    component    TEXT NOT NULL,
    hour         SMALLINT NOT NULL,
    won          BOOLEAN NOT NULL,
    price        DOUBLE PRECISION,
    source_file  TEXT NOT NULL,
    posted_at    TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (asset_code, trading_day, market, component, hour)
);
CREATE TABLE IF NOT EXISTS marketdata.shandong_storage_bid_daily (
    asset_code            TEXT NOT NULL,
    trading_day           DATE NOT NULL,
    bid_date              DATE NOT NULL,
    mode                  TEXT,
    charge                DOUBLE PRECISION,
    discharge             DOUBLE PRECISION,
    efficiency            DOUBLE PRECISION,
    freq_bid              BOOLEAN NOT NULL,
    freq_price            DOUBLE PRECISION,
    status_24h            JSONB,
    status_source         TEXT,
    submitted_at          TIMESTAMPTZ,
    cutoff                TEXT NOT NULL,
    cutoff_provisional    BOOLEAN NOT NULL,
    unlisted_sender       BOOLEAN NOT NULL,
    effective_message_ids JSONB NOT NULL,
    messages              JSONB NOT NULL,
    raw_text              TEXT,
    updated_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (asset_code, trading_day)
);
