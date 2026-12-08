import os, sys, json, re, boto3
sys.path.insert(0, os.getcwd())
from shared.anthropic_client import make_client
s3 = boto3.client("s3"); B = "bess-uploader-data-chen-singp-2026"
s3.download_file(B, "tmp/mech/articles.json", "/tmp/a.json")
arts = json.load(open("/tmp/a.json")); cli = make_client(os.environ.get("ANTHROPIC_API_KEY", ""))
TOOL = {"name": "submit_rows", "description": "提交文章中的机制竞价通告/结果记录",
  "input_schema": {"type": "object", "properties": {"rows": {"type": "array", "items": {"type": "object", "properties": {
    "province": {"type": "string"}, "batch": {"type": "string", "description": "如 2027年、2027年上半年、2026年第2次"},
    "kind": {"type": "string", "enum": ["结果", "通告"]},
    "tech": {"type": "string", "description": "风电/光伏/分布式光伏/集中式光伏/海上风电/全部 等"},
    "price": {"type": "string", "description": "出清机制电价 元/kWh（结果）"},
    "price_floor": {"type": "string"}, "price_cap": {"type": "string"},
    "volume": {"type": "string", "description": "机制电量规模，保留原文单位，如 85亿度 或 5501290 MWh"},
    "projects": {"type": "string"}, "ratio_limit": {"type": "string", "description": "单项目机制电量比例上限"},
    "term_years": {"type": "string"}, "date": {"type": "string", "description": "公示/发布日期 YYYY-MM-DD"},
    "change": {"type": "string", "description": "原文给出的同比/环比变化"}, "note": {"type": "string"}},
    "required": ["province", "batch", "kind", "tech"]}}}, "required": ["rows"]}}
SYS = ("从这篇文章中提取各省新能源机制电价竞价的「结果」（出清电价、电量、项目数）和「通告」（竞价启动：上下限、电量规模、执行期限、比例上限）。"
       "只提取文章标题和正文中明确写出的数字，照抄，不推算不换算；文章没写的字段留空。按省份、批次、技术类型各一行；"
       "跨省汇总文章中出现的各省数据也要逐省提取。没有机制竞价数据时提交空列表。")
def norm(raw):
    if isinstance(raw, str):
        try: raw = json.loads(raw)
        except ValueError: raw = [json.loads(m) for m in re.findall(r"\{[^{}]*\}", raw) if m]
    return [r for r in (raw or []) if isinstance(r, dict)]
NUM = re.compile(r"\d+(?:\.\d+)?")
for a in arts:
    src = (a.get("title", "") + "\n" + a.get("text", ""))
    try:
        resp = cli.messages.create(model="claude-sonnet-4-6", max_tokens=6000, system=SYS, tools=[TOOL],
            tool_choice={"type": "tool", "name": "submit_rows"},
            messages=[{"role": "user", "content": f"标题：{a.get('title')}\n发布日期：{a.get('date')}\n\n正文：\n{a.get('text','')[:14000]}"}])
        rows = []
        for b in resp.content:
            if getattr(b, "type", None) == "tool_use": rows = norm(b.input.get("rows"))
        flat = src.replace(",", "")
        for r in rows:
            nums = [n for k in ("price", "price_floor", "price_cap", "volume", "projects", "ratio_limit", "term_years") for n in NUM.findall(str(r.get(k) or "").replace(",", ""))]
            r["unverified"] = [n for n in nums if n not in flat]
            r["src_i"] = a["i"]; r["src_title"] = a.get("title"); r["src_url"] = a["url"]; r["src_date"] = a.get("date")
            print("ROW", json.dumps(r, ensure_ascii=False), flush=True)
        print("ART", a["i"], len(rows), flush=True)
    except Exception as e:
        print("ERR", a["i"], repr(e)[:200], flush=True)
