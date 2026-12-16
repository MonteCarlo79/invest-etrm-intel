"""The Trader app (mengxi-dashboard) shows the 滨州 feed data in its own top-level tab."""
import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def test_mengxi_dashboard_has_a_binzhou_tab():
    tree = ast.parse((ROOT / "apps/mengxi-dashboard/app.py").read_text())
    assign = next(n for n in ast.walk(tree) if isinstance(n, ast.Assign) and isinstance(n.value, ast.Call)
                  and getattr(n.value.func, "attr", "") == "tabs" and isinstance(n.targets[0], ast.Tuple)
                  and len(n.targets[0].elts) > 10)   # the top-level tab bar, not a sub-tab row
    labels = [e.value for e in assign.value.args[0].elts]
    assert labels[-1] == "滨州储能" and len(assign.targets[0].elts) == len(labels)
