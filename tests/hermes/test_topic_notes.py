from services.hermes import topic_notes as tn

DOSSIER = """---
updated: 2026-12-04
---
# 甘肃 电力市场档案

## 数据快照
| a | b |

## Q1 装机/电量/外来电/储能基本盘
- 风电 30 GW（《X》，入库 2026-11-01）

## Q2 火电小时数与容量补偿
- 330 元/kW·年（《Y》，入库 2026-10-01）

## 开放问题
1. something
"""


def test_split_sections():
    s = tn.split_sections(DOSSIER)
    assert set(s) == {"Q1", "Q2"}
    assert "330 元/kW·年" in s["Q2"] and "风电" not in s["Q2"]


def test_topic_input_marks_missing():
    txt = tn.topic_input("Q2", {"甘肃": tn.split_sections(DOSSIER), "山东": {}})
    assert "### 甘肃" in txt and "330" in txt
    assert "### 山东" in txt and "（档案无此节）" in txt


def test_note_filename():
    assert tn.note_path("Q7", "储能价差与调频收益") == "topics/Q7 储能价差与调频收益.md"
    assert "/" not in tn.note_path("Q12", "交易政策（中长期/偏差/双边）").split("/", 1)[1]
