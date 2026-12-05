-- db/ddl/marketdata/option_opportunity_cards_kind_migration.sql
-- Weekly brief (2026-12-05): add card kind 'signal' (asset_type 'market').
-- ONE-OFF migration for the existing table, applied once at deploy with the
-- owner's yes (one-off task on the deal-structurer image). Deliberately NOT
-- in option_opportunity_cards.sql: store.ensure_table runs that file before
-- every save, and DROP/ADD CONSTRAINT takes an ACCESS EXCLUSIVE lock plus a
-- full validation scan. Fresh databases get the CHECK inline from the CREATE.
-- The inline CHECK is unnamed, so Postgres auto-names it
-- option_opportunity_cards_kind_check (precedent market_maker_migration.sql).
-- Rollback: DROP the constraint and ADD it back with ('permit','mna','trading')
-- (fails while any kind='signal' rows exist; delete those first).
SET lock_timeout = '5s';
ALTER TABLE marketdata.option_opportunity_cards DROP CONSTRAINT IF EXISTS option_opportunity_cards_kind_check;
ALTER TABLE marketdata.option_opportunity_cards ADD CONSTRAINT option_opportunity_cards_kind_check
  CHECK (kind IN ('permit','mna','trading','signal'));
