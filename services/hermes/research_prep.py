"""Knowledge-base context for field-research (调研) question lists, organised by the 16 topics of the
《省份调研主线框架》 (knowledge/research/province_research_framework.md).

Why: the generic retrieval searched with the words of the request ("帮我准备…问题清单"), so it either
timed out on the 2.9M-chunk table or returned excerpts *about* 调研 rather than what the knowledge base
knows per topic — and Hermes wrote generic questions. Here the search is restricted to the province's
own documents (fast at any table size) and run once per topic; topics with no hits are listed as gaps
so the B档 (知识库未覆盖) section is grounded too.
"""
from __future__ import annotations

import logging
import re

logger = logging.getLogger(__name__)

PROVINCES = [
    "蒙西", "蒙东", "冀北", "河北南网", "内蒙古", "北京", "天津", "河北", "山西", "辽宁", "吉林", "黑龙江", "上海",
    "江苏", "浙江", "安徽", "福建", "江西", "山东", "河南", "湖北", "湖南", "广东", "广西", "海南", "重庆", "四川",
    "贵州", "云南", "西藏", "陕西", "甘肃", "青海", "宁夏", "新疆",
]

TOPICS: list[tuple[str, str, list[str]]] = [
    ("Q1", "装机/电量/外来电/储能基本盘", ["装机", "发电量", "用电量", "外来电", "储能装机"]),
    ("Q2", "火电小时数与容量补偿", ["利用小时", "容量电价", "容量补偿"]),
    ("Q3", "136机制电价", ["机制电价", "136号", "机制电量", "竞价"]),
    ("Q4", "新增装机规划", ["新增装机", "十五五", "并网规模"]),
    ("Q5", "跨省通道与外送", ["外送", "跨省", "通道", "省间"]),
    ("Q6", "用电新增", ["用电增长", "负荷增长", "最大负荷"]),
    ("Q7", "储能价差与调频收益", ["调频", "峰谷价差", "辅助服务", "储能收益"]),
    ("Q8", "系统运行费", ["系统运行费"]),
    ("Q9", "售电收益与批零价差", ["批零", "售电", "零售"]),
    ("Q10", "现货分摊", ["分摊", "不平衡资金"]),
    ("Q11", "新能源限电率", ["弃风", "弃光", "限电", "利用率"]),
    ("Q12", "交易政策（中长期/偏差/双边）", ["中长期", "长协", "偏差", "双边"]),
    ("Q13", "煤价", ["煤价", "电煤"]),
    ("Q14", "明年签约策略", ["签约", "年度交易"]),
    ("Q15", "绿电绿证", ["绿电", "绿证"]),
    ("Q16", "售电利润上限与超额收益回收", ["超额收益", "利润上限", "超额回收"]),
]

_PER_TOPIC = 2
_EXCERPT = 320


def find_province(text: str) -> str | None:
    for p in PROVINCES:  # longer/specific names first in the list (蒙西 before 内蒙古)
        if p in (text or ""):
            return p
    return None


def _excerpt(text: str, kws: list[str]) -> str:
    pos = min((text.find(k) for k in kws if k in text), default=0)
    start = max(0, pos - 80)
    return re.sub(r"\s+", " ", text[start:start + _EXCERPT]).strip()


def research_prep_context(text: str, pg_url: str, max_chars: int = 14000) -> str:
    """Topic-organised KB context for a 调研 request naming a province; '' when none is named."""
    prov = find_province(text)
    if not prov:
        return ""
    import psycopg2
    like = f"%{prov}%"
    with psycopg2.connect(pg_url, options="-c statement_timeout=20000") as c, c.cursor() as cur:
        cur.execute(
            """SELECT id, coalesce(title, file_name), created_at::date
               FROM staging.spot_knowledge_docs
               WHERE active AND (province = %s OR title ILIKE %s OR file_name ILIKE %s OR source_name ILIKE %s)
                 AND coalesce(title, file_name) NOT LIKE '%%归档%%'   -- superseded copies
               ORDER BY created_at DESC LIMIT 400""", (prov, like, like, like))
        docs = cur.fetchall()
        if not docs:
            return (f"--- 调研资料（知识库按主题检索：{prov}）---\n知识库中没有{prov}相关文档。"
                    "所有主题均为「知识库未覆盖」。\n--- END ---")
        doc_ids = [d[0] for d in docs]
        titles = {d[0]: (d[1], d[2]) for d in docs}
        parts = [f"--- 调研资料（知识库按主题检索：{prov}，共 {len(docs)} 篇相关文档）---",
                 "以下为各主题在知识库中的原文摘录（A档依据）；标注「未覆盖」的主题请归入 B档。"]
        gaps = []
        for qid, label, kws in TOPICS:
            cur.execute(
                f"""SELECT c.doc_id, c.chunk_text,
                           ({' + '.join('(c.chunk_text ILIKE %s)::int' for _ in kws)}) AS hits
                    FROM staging.spot_knowledge_chunks c JOIN staging.spot_knowledge_docs d ON d.id = c.doc_id
                    WHERE c.doc_id = ANY(%s) AND ({' OR '.join('c.chunk_text ILIKE %s' for _ in kws)})
                    ORDER BY hits DESC,
                             coalesce(substring(coalesce(d.title, d.file_name) from '20[0-9]{{2}}'), '0') DESC,
                             c.doc_id DESC
                    LIMIT %s""",
                [f"%{k}%" for k in kws] + [doc_ids] + [f"%{k}%" for k in kws] + [_PER_TOPIC * 3])
            rows, seen_docs = [], set()
            for doc_id, chunk, _ in cur.fetchall():
                if doc_id in seen_docs:
                    continue
                seen_docs.add(doc_id)
                rows.append((doc_id, chunk))
                if len(rows) >= _PER_TOPIC:
                    break
            if not rows:
                gaps.append(f"{qid} {label}")
                continue
            parts.append(f"【{qid} {label}】")
            for doc_id, chunk in rows:
                t, d = titles[doc_id]
                parts.append(f"- 《{t[:60]}》({d}): {_excerpt(chunk, kws)}")
        parts.append("【知识库未覆盖】" + ("；".join(gaps) if gaps else "无"))
        parts.append("--- END 调研资料 ---")
    out = "\n".join(parts)
    return out if len(out) <= max_chars else out[:max_chars] + "\n…[截断]\n--- END 调研资料 ---"
