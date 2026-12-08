# Usage: fetch (Mac) → extract (ECS hermes td, S3 tmp/mech/) → build note. Inputs: /tmp/wx/mech/{urls.txt,articles.json,rows.json}, /tmp/mech_gw.json.
"""Build knowledge/topics/136机制竞价结果.md from: ② 国网汇总表 rows (/tmp/mech_gw.json),
hand-added rounds (EXTRA), and 智汇光伏 article extractions (/tmp/wx/mech/rows.json)."""
import json, os, re, collections

V = os.path.expanduser("~/Library/CloudStorage/OneDrive-Personal/ETRM/bess-platform/knowledge")
ALIAS = {"河北": "河北南网", "河北（冀北电网）": "冀北", "河北（河北南网）": "河北南网", "冀北电网": "冀北"}
REGIONS = [("华北", ["山西", "河北南网", "冀北", "北京", "天津", "山东", "蒙西"]), ("东北", ["辽宁", "吉林", "黑龙江", "蒙东"]),
           ("西北", ["甘肃", "宁夏", "青海", "陕西", "新疆"]), ("华东", ["上海", "江苏", "浙江", "安徽", "福建"]),
           ("华中", ["河南", "湖北", "湖南", "江西", "四川", "重庆"]), ("南方", ["广东", "广西", "云南", "贵州", "海南"])]
DOSSIERS = {f[:-3] for f in os.listdir(f"{V}/provinces") if f.endswith(".md") and not f.startswith("_")}

def num(s):
    return re.sub(r"元/(千瓦时|kWh)", "", str(s or "")).strip()

def price(s):
    s = num(s)
    m = re.match(r"^(\d+(?:\.\d+)?)元?/兆瓦时$", s)
    return f"{float(m.group(1))/1000:g}" if m else s

def vol(s):
    s = str(s or "").strip()
    m = re.match(r"^([\d.,]+)\s*(MWh|兆瓦时)$", s.replace(" ", ""))
    if m:
        mwh = float(m.group(1).replace(",", ""))
        return f"{mwh/1e5:,.2f} 亿度（{mwh:,.0f} MWh）"
    return s.replace("亿千瓦时", " 亿度").replace("亿kWh", " 亿度")

res = collections.defaultdict(list)      # province -> rows (batch, tech, price, volume, projects, date, src)
notices = collections.defaultdict(list)  # province -> rows (batch, tech, floor-cap, volume, ratio, term, date, src)
for p, yr, typ, n, mwh, pr in json.load(open("/tmp/mech_gw.json")):
    if p == "北":
        continue
    res[ALIAS.get(p, p)].append((f"{yr} 年", typ, f"{pr:g}", f"{mwh/1e5:,.2f} 亿度", f"{n:,}", "—", "②"))

EXTRA = {
    "黑龙江": [("2025-11 批次", "风电", "0.228111", "—", "—", "2025-11", "④")],
    "广东": [("市场临时出清（批次待核）", "—", "0.36", "46.53 亿度（4,652,848 MWh）", "—", "—", "⑥")],
    "四川": [("2025—2026 年度", "风电", "0.393", "8.8 亿度", "16", "2025-12-31 公告，执行 12 年", "⑦"),
             ("2025—2026 年度", "光伏", "0.372997", "约 41.28 亿度", "13,177", "2025-12-31 公告，执行 12 年", "⑦")],
    "浙江": [("2026 年第 1 次", "光伏为主", "0.3816", "42.90 亿度", "—", "2026-04-29 通知（浙发改能源〔2026〕88号），执行 12 年", "⑧")],
    "新疆": [("2025 年", "风电", "0.252", "185 亿度", "—", "—", "①"), ("2025 年", "光伏", "0.235", "36 亿度", "—", "—", "①"),
             ("2026 年", "风电", "0.21", "130.62 亿度", "—", "—", "①"), ("2026 年", "光伏", "0.15", "67.64 亿度", "—", "—", "①"),
             ("2027 年第二批（下半年）", "风电", "0.216", "66.2 亿度（6,620,100 MWh）", "17", "2026-12-07 公示，执行 10 年", "①"),
             ("2027 年第二批（下半年）", "光伏（含 2 个光热）", "0.258", "29.05 亿度（2,905,400 MWh）", "37", "2026-12-07 公示，执行 10 年", "①")],
}
for p, rs in EXTRA.items():
    res[p] += rs

arts = {}
seen = set()
for r in json.load(open("/tmp/wx/mech/rows.json")):
    p = ALIAS.get(r["province"], r["province"])
    i = r["src_i"]; arts[i] = (r["src_title"], r["src_date"], r["src_url"])
    tag = f"智汇光伏 #{i}"
    if r["kind"] == "结果" and r.get("price"):
        key = (p, r["batch"], r["tech"], price(r["price"]))
        if key in seen:
            continue
        seen.add(key)
        res[p].append((r["batch"].replace("年", " 年", 1) if re.match(r"^20\d\d年", r["batch"]) else r["batch"], r["tech"],
                       price(r["price"]), vol(r.get("volume")) or "—", r.get("projects") or "—",
                       (r.get("date") or r.get("src_date") or "—") + (f"；{r['change']}" if r.get("change") else ""), tag))
    elif r["kind"] == "通告":
        rng = "–".join(x for x in (num(r.get("price_floor")), num(r.get("price_cap"))) if x) or "—"
        notices[p].append((r["batch"], r["tech"], rng, vol(r.get("volume")) or "—", r.get("ratio_limit") or "—",
                           r.get("term_years") or "—", r.get("date") or r.get("src_date") or "—", tag))

def yr(batch):
    m = re.search(r"(20\d\d)", batch)
    h = 0.2 if ("下半年" in batch or "第二批" in batch) else (0.1 if "上半年" in batch else 0)
    return (int(m.group(1)) if m else 0) + h

def link(p, text=None):
    return f"[[provinces/{p}\\|{text or p}]]" if p in DOSSIERS else (text or p)

out = ["---", "note_type: topic", "topic: Q3", "updated: 2026-12-08", "tags: [topic, Q3, 136机制, 机制竞价]", "---", "",
       "# 136 机制竞价结果汇总（按省、按批次）", "",
       "> 各省新能源机制电价竞价的出清结果与竞价通告，每行注明来源。② 汇总表按「执行年度 × 项目类型」给出平均机制电价；"
       "智汇光伏 #n 为文章编号（见文末）。新结果出来时转发链接即可追加。相关：[[topics/Q3 136机制电价|Q3 跨省对比]] · [[topics/_index|主题总览]]", "",
       "## 跨省速览（最新一批出清，元/kWh）", "", "| 省份 | 风电 | 光伏 | 批次 |", "|---|---|---|---|"]
for _, ps in REGIONS:
    for p in ps:
        if p not in res:
            continue
        rows = sorted(res[p], key=lambda r: -yr(r[0]))
        w = next(((r[2], r[0]) for r in rows if "风" in r[1]), None)
        s = next(((r[2], r[0]) for r in rows if "光" in r[1] or r[1] in ("全部", "新能源")), None)
        b = max([x[1] for x in (w, s) if x], key=yr) if (w or s) else "—"
        out.append(f"| {link(p)} | {w[0] if w else '—'} | {s[0] if s else '—'} | {b} |")
for reg, ps in REGIONS:
    present = [p for p in ps if p in res or p in notices]
    if not present:
        continue
    out += ["", f"## {reg}"]
    for p in present:
        out += ["", f"### {p} → " + (f"[[provinces/{p}|{p}档案]]" if p in DOSSIERS else "无档案")]
        if p in res:
            out += ["", "**出清结果**", "", "| 批次/年度 | 类型 | 机制电价（元/kWh） | 机制电量 | 项目数 | 公示/发布 | 来源 |", "|---|---|---|---|---|---|---|"]
            out += [f"| {' | '.join(r)} |" for r in sorted(res[p], key=lambda r: -yr(r[0]))]
        if p in notices:
            out += ["", "**竞价通告**", "", "| 批次 | 类型 | 上下限（元/kWh） | 电量规模 | 单项目比例上限 | 执行期限（年） | 发布 | 来源 |", "|---|---|---|---|---|---|---|---|"]
            out += [f"| {' | '.join(r)} |" for r in sorted(notices[p], key=lambda r: -yr(r[0]))]
out += ["", "## 来源",
        "- ① 智汇光伏《新疆2027下半年机制竞价：57个项目，光伏0.258元/度，风电0.216元/度！微降》https://mp.weixin.qq.com/s/EG8D2kqYnonekozoQNCXXg",
        "- ② 国网区域机制竞价情况（汇总表，2026-10-13 更新，KB #10554）：国网经营区按执行年度 × 项目类型的项目数、机制电量合计、平均机制电价（不含南方电网与蒙西）",
        "- ④ 北极星风力发电网《风电电价上涨25%！黑龙江2027年上半年机制电价竞价结果出炉》（KB #7567）",
        "- ⑥ 广东电力交易中心「新能源机制竞价市场临时出清结果」图（KB #10003，批次与日期待核）",
        "- ⑦ 四川省发改委《关于公布2025—2026年度增量新能源项目机制电量电价竞价结果的公告》（2025-12-31，KB #8348）",
        "- ⑧ 浙江省发改委 浙江省能源局 浙发改能源〔2026〕88号（2026-04-29，KB #8907）",
        "", "**智汇光伏文章（2026-09-03 → 12-07，主人提供链接，2026-12-08 收录）**", ""]
out += [f"- #{i} {t}（{d}）{u}" for i, (t, d, u) in sorted(arts.items())]
out += ["", "## 缺口", "- 蒙西、蒙东：暂无机制竞价结果数据。", "- 云南、贵州、海南：仅有部分批次或仅有通告，待后续文章补充。"]
open(f"{V}/topics/136机制竞价结果.md", "w", encoding="utf-8").write("\n".join(out) + "\n")
print("result provinces", len(res), "notice provinces", len(notices), "articles", len(arts))
