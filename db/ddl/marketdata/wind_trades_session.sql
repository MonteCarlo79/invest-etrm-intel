-- 零碳46 (悦盛昌渠) raw per-session 省内 成交单 (from August 2026, when the
-- exchange stopped shipping a monthly 总表). One row per session x delivery month.
-- Kept apart from wind_trades so Market Maker's wind_trades_frame does not
-- ingest these until that is decided. MWh = MW x 0.25 h; price is MWh-weighted.

CREATE TABLE IF NOT EXISTS marketdata.wind_trades_session (
    id              SERIAL PRIMARY KEY,
    asset_name      TEXT NOT NULL,
    delivery_month  DATE NOT NULL,            -- first of month
    product         TEXT NOT NULL,            -- 品种 (from filename)
    window_start    DATE NOT NULL,            -- delivery window in filename
    window_end      DATE NOT NULL,
    volume_mwh      NUMERIC,                  -- net of negative 置换 / 月内融合 MW
    energy_price    NUMERIC,                  -- 元/MWh
    source_file     TEXT NOT NULL,
    loaded_at       TIMESTAMPTZ DEFAULT NOW()
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_wind_trades_session
    ON marketdata.wind_trades_session (asset_name, delivery_month, product, window_start, window_end);
