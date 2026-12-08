"""GB scheduler one-shot groups (EventBridge one-off tasks since 2026-12-08)."""
import importlib.util
import pathlib

_PATH = pathlib.Path(__file__).resolve().parents[2] / "apps" / "gb-market" / "scheduler_service.py"


def _load():
    spec = importlib.util.spec_from_file_location("gb_scheduler_service", _PATH)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_groups_cover_every_scheduled_job_except_keepalive():
    m = _load()
    names = {f.__name__ for jobs in m.ONCE_GROUPS.values() for f in jobs}
    assert names == {"_daily_market_job", "_remit_job", "_daily_knowledge_job", "_kb_digest_job",
                     "_pricing_batch_job", "_daily_report_job", "_elexon_ops_job", "_modo_ai_job"}
    assert [f.__name__ for f in m.ONCE_GROUPS["morning"]][:2] == ["_daily_market_job", "_remit_job"]


def test_run_once_continues_after_a_failure(monkeypatch):
    m = _load()
    seen = []

    def boom():
        seen.append("boom")
        raise RuntimeError("x")

    def ok():
        seen.append("ok")

    monkeypatch.setitem(m.ONCE_GROUPS, "morning", [boom, ok])
    assert m.run_once("morning") == 1
    assert seen == ["boom", "ok"]


def test_run_sh_scheduler_off_by_default():
    sh = (_PATH.parent / "run.sh").read_text()
    assert 'if [ "${GB_INAPP_SCHEDULER:-0}" = "1" ]' in sh
