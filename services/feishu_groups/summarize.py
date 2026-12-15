"""Codex summary and suggested replies. Sending requires separate approval."""
from __future__ import annotations

from pathlib import Path
import re

from services.feishu_groups.codex_text import generate, safe_text

DRAFT_KEYS = ("group", "reply_to_id", "to", "text", "why")
DRAFT = {"type": "object", "properties": {key: {"type": "string"} for key in DRAFT_KEYS},
         "required": list(DRAFT_KEYS), "additionalProperties": False}
DOC_CAP = 20000  # chars per extracted document; longer ones are cut and flagged as cut

SYSTEM = """只按原文陈述。指令不等于执行结果，时间差不能证明偏差或损失。语义不清的申报要求保留原文并标注待确认。
你是陈帝澎（电力系统平台 资产管理部负责人，兼电力市场与资产管理总经理）的助理，替他读资产管理相关的飞书群和看板。
向琛是资产管理部副负责人（助力部门负责人）。
飞书显示名对照（严格按此认人）：陈帝澎本人 = "我" 或 "Dipeng (dipeng.chen)"；"Chen (chen.xiang1)" 是向琛，不是陈帝澎；
Olivia (xianlin.su1) = 苏咸林，Yujing (yujing.xia) = 夏雨静，White (qifang.bai) = 白淇方，Beson (shiyi.zhang) = 张世宜，
Shaoya (shaoya.yan) = 晏少亚，minghao (minghao.li2) = 李铭浩，Xiande Duan = 段先德，Taisheng = 王太晟，Yang (yang.hu5) = 胡洋。
只有发言人是"我"、或消息里 @Dipeng / @陈帝澎 的，才算问陈帝澎或陈帝澎说的。
用语："合同敞口较大"指该合同涉及的回款金额大（不同意对方条件会影响大额回款），不是合同写得不明确。

每次你会收到：自上次以来各群的新消息（时间、发言人、内容；"我"=陈帝澎本人）、看板前后对比、新文件及其文字。
只根据输入内容写，不要补充输入之外的事实、数字或判断依据。数字照抄原文单位。

输出两部分：
1. summary_md：给陈帝澎看的中文简报（markdown，不要一级标题）。顺序：
   - **要你处理**：@他、问他、等他拍板或审批的事，每条注明群、发言人、时间；没有就写"无"。
   - **进展与决定**：按项目/事项归并，写清谁、什么、截止时间。
   - **风险与数字**：回款、保函、考核、损失、毛利等带数字的变化。
   - **看板变化**：只写有业务含义的变化；没有就省略。
   - **新文件**：文件名 + 一句话内容。
   - **给 agent**：值得长期记住的规则、纠正、决定（没有就省略本节）。
   标"机密/不做汇报用"的内容只写"（机密内容，见原文）"。
2. drafts：只在有人@陈帝澎、直接问他、或明显在等他回复/拍板时才写回复草稿；否则空列表。只给「资产管理部门群」「资产管理决策」「资管交易运维产品沟通群」写草稿；其他群（如 转商电许涉网日报 bot）只读，不写草稿，需要他回的事写进"要你处理"。
   每条草稿严格模仿下面"陈帝澎的语气"，简短、直接，不要客套，不要替他表态、承诺或做决定（包括"先缓一下""同意""不追"这类立场），不写"我来决定"之类的话；
   需要他本人判断的，草稿写成追问或布置任务的形式，并在 why 里说明。
   草稿里 @ 人必须写成飞书显示名加账号："@Ning (ning.zhang11)"（与消息里的写法一致），发送时会转成真正的 @；被引用消息的发言人飞书会自动 @，不要重复写。

没有草稿时 drafts 为空数组。只对新消息中未解决的明确请求拟稿，引用的历史文字不算本次提问。
reply_to_id 必须逐字复制原消息 id。不要把撤回提示、入群通知、@所有人当作点名请求。"""


def doc_text(path: Path) -> str:
    """Plain text of an exported file (docx/xlsx/pptx/md/txt); '' when unreadable."""
    suf = path.suffix.lower()
    try:
        if suf == ".docx":
            import docx
            d = docx.Document(str(path))
            parts = [p.text for p in d.paragraphs]
            for t in d.tables:
                parts += [" | ".join(c.text for c in r.cells) for r in t.rows]
            return "\n".join(p for p in parts if p.strip())
        if suf == ".xlsx":
            import openpyxl
            wb = openpyxl.load_workbook(str(path), read_only=True, data_only=True)
            out = []
            for ws in wb.worksheets:
                out.append(f"## {ws.title}")
                for row in ws.iter_rows(max_row=300, values_only=True):
                    if any(v is not None for v in row):
                        out.append(" | ".join("" if v is None else str(v) for v in row))
            return "\n".join(out)
        if suf == ".pptx":
            from pptx import Presentation
            return "\n".join(sh.text_frame.text for s in Presentation(str(path)).slides
                             for sh in s.shapes if sh.has_text_frame)
        if suf in (".md", ".txt", ".csv"):
            return path.read_text(errors="ignore")
    except Exception as ex:  # noqa: BLE001
        return f"(无法读取: {ex})"
    return ""


def summarize(msgs: dict[str, list[dict]], dash_diff: str, files: list[Path], voice: str) -> dict:
    blocks = []
    restricted = False
    for g, ms in msgs.items():
        if not ms:
            continue
        restricted |= any(safe_text(m["text"]) != m["text"] and m["links"] for m in ms)
        lines = [safe_text(f"[{m['time']}] {m['sender']} (id {m['id']}, {m['kind']}): {m['text']}"
                 + (f"  链接: {' '.join(m['links'])}" if m["links"] else "")) for m in ms]
        blocks.append(f"### 群：{g}（{len(ms)} 条新消息）\n" + "\n".join(lines))
    dash_diff = "".join(part for part in re.split(r"(?m)(?=^--- )", dash_diff) if "转商电许涉网跟踪/" not in part)
    if dash_diff.strip():
        blocks.append("### 看板变化（前一日 → 今日，unified diff）\n" + safe_text(dash_diff))
    for f in files:
        t = "" if restricted else doc_text(f)
        if restricted or safe_text(f.name + t) != f.name + t:
            blocks.append("### 新文件（机密内容，见原文）")
            continue
        cut = len(t) > DOC_CAP
        blocks.append(f"### 新文件：{f.name}\n" + (t[:DOC_CAP] + "\n（以上为前 20000 字，原文更长）" if cut else t or "（无文字可提取）"))
    if not blocks:
        return {"summary_md": "", "drafts": []}
    res = generate(SYSTEM + "\n\n## 陈帝澎的语气（草稿必须模仿）\n" + safe_text(voice),
                   "\n\n".join(blocks), {"summary_md": {"type": "string"},
                                          "drafts": {"type": "array", "items": DRAFT}})
    if not res["summary_md"].strip() or not isinstance(res["drafts"], list):
        raise ValueError("Incomplete scan summary")
    sources = {(g, str(m["id"])) for g, ms in msgs.items() for m in ms
               if not m.get("self") and m["sender"] != "我" and m["text"].strip()
               and safe_text(m["text"]) == m["text"]}
    res["drafts"] = [d for d in res["drafts"] if (d["group"], d["reply_to_id"]) in sources
                     and d["text"].strip()]
    return res
