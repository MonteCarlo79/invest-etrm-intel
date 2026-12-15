"""The 蒙西 nomination pipeline (services/wecom_nominations/run_daily.py) without its own Feishu fetch:
classify what is in the drop (Codex's workbooks included), parse, and ship to RDS. capture_upload runs
this with the nomination job's working directory, because that job's OneDrive mirror path is relative.
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from services.wecom_nominations import run_daily  # noqa: E402

if __name__ == "__main__":
    run_daily.fetch_feishu = lambda: run_daily.logger.info("feishu: skipped (capture_upload ships Codex's files)")
    run_daily.main()
