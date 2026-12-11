-- marketdata.retail_monthly_pnl_v — retail book P&L by province × month,
-- straight from the 交易中心 settlement bills (rm_settlements / rm_settlement_items).
-- Consumer: work09 (read-only, local replica). Units: MWh / 元 / 元/MWh.
--
-- Hierarchy rule: bills list subject codes at several depths (01 ⊃ 0101 ⊃ 0101020300).
-- Per settlement and side, a line counts when no ANCESTOR code (proper prefix) is
-- present on the same side. Zero-padded codes ('03010000', 安徽) are never ancestors:
-- the 安徽 bill prints them as standalone lines beside 10-digit siblings.
--   retail_revenue_yuan  = Σ sell-side (售电侧) top lines   (NULL when the bill has no sell side: 浙江)
--   wholesale_cost_yuan  = Σ buy-side (购电侧) top lines
--   profit_yuan          = printed 售电公司收益 (rm_settlements.total_amount_cny, total_kind='margin',
--                          sell side present); before channel fee
--   tie_gap_yuan         = (revenue − cost) − printed; non-zero = bill layout quirk, inspect
--                          (福建 2026-03: 返还 lines coded 0302 printed under 0204)
--   retail_volume_mwh    = Σ volume of sell-side 01-tree top lines (电能量)
--   wholesale_volume_mwh = bill header 结算电量 (raw_data.settled_volume_mwh — what the 交易中心
--                          reports); falls back to Σ buy-side 01-tree top lines
--   channel_fee_yuan     = NULL (not on bills; do not estimate)
--   benchmark_price      = volume-weighted rm_market_benchmarks over channels, best-ranked
--                          source per province-month (disclosure > review(_hourly) > infohub)
-- 山东 7021 spot-subtotal files (total_kind='spot_subtotal') are excluded: they are a
-- spot-only bill, not the monthly settlement.
CREATE OR REPLACE VIEW marketdata.retail_monthly_pnl_v AS
WITH it AS (
    SELECT s.id AS sid, si.id AS iid, si.counterparty AS side,
           substring(si.notes FROM '^(\d+)') AS code,
           si.volume_mwh, si.amount_cny
    FROM marketdata.rm_settlements s
    JOIN marketdata.rm_books b ON b.id = s.book_id AND b.book_type = 'load'
    JOIN marketdata.rm_settlement_items si ON si.settlement_id = s.id
    WHERE COALESCE(s.raw_data->>'total_kind', 'margin') = 'margin'
), top AS (
    SELECT it.* FROM it
    WHERE it.code IS NULL OR NOT EXISTS (
        SELECT 1 FROM it p
        WHERE p.sid = it.sid AND p.side = it.side
          AND p.code IS NOT NULL AND p.code NOT LIKE '%00'
          AND length(p.code) < length(it.code)
          AND left(it.code, length(p.code)) = p.code)
), agg AS (
    SELECT sid,
           bool_or(side = '售电侧')                                              AS has_sell,
           SUM(amount_cny) FILTER (WHERE side = '售电侧')                        AS revenue,
           SUM(amount_cny) FILTER (WHERE side = '购电侧')                        AS cost,
           SUM(volume_mwh) FILTER (WHERE side = '售电侧' AND code LIKE '01%')    AS rvol,
           SUM(volume_mwh) FILTER (WHERE side = '购电侧' AND code LIKE '01%')    AS wvol
    FROM top GROUP BY sid
), bench AS (
    SELECT province, month,
           SUM(avg_price_cny_mwh * volume_mwh) / NULLIF(SUM(volume_mwh), 0) AS px_vw,
           AVG(avg_price_cny_mwh)                                         AS px_avg,
           source
    FROM (
        SELECT mb.*, dense_rank() OVER (PARTITION BY province, month ORDER BY
                 CASE source WHEN 'disclosure' THEN 0 WHEN 'review' THEN 1
                             WHEN 'review_hourly' THEN 1 WHEN 'infohub' THEN 2 ELSE 9 END) AS rk
        FROM marketdata.rm_market_benchmarks mb
    ) r WHERE rk = 1
    GROUP BY province, month, source
)
SELECT split_part(b.name, '-', 2)                          AS province,
       s.settlement_month                                  AS month,
       s.book_id,
       ROUND(a.rvol, 3)                                    AS retail_volume_mwh,
       ROUND(a.revenue, 2)                                 AS retail_revenue_yuan,
       ROUND(COALESCE((s.raw_data->>'settled_volume_mwh')::numeric, a.wvol), 3)
                                                           AS wholesale_volume_mwh,
       ROUND(a.cost, 2)                                    AS wholesale_cost_yuan,
       CASE WHEN a.has_sell THEN s.total_amount_cny END    AS profit_yuan,
       CASE WHEN a.has_sell
            THEN ROUND(a.revenue - a.cost - s.total_amount_cny, 2) END AS tie_gap_yuan,
       NULL::numeric                                       AS channel_fee_yuan,
       ROUND(COALESCE(bn.px_vw, bn.px_avg), 2)             AS benchmark_price,
       bn.source                                           AS benchmark_source,
       'settlement_bill:' || s.file_name                   AS source,
       s.status                                            AS settlement_status
FROM marketdata.rm_settlements s
JOIN marketdata.rm_books b ON b.id = s.book_id AND b.book_type = 'load'
JOIN agg a ON a.sid = s.id
LEFT JOIN bench bn ON bn.province = split_part(b.name, '-', 2)
                  AND bn.month = s.settlement_month;

COMMENT ON VIEW marketdata.retail_monthly_pnl_v IS
  'Retail book P&L by province×month from settlement bills; see db/views/retail_monthly_pnl_v.sql';
