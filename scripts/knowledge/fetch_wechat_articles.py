import re, html, json, time, random, urllib.request
UA = "Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.0 Mobile/15E148 Safari/604.1"
out = []
urls = [u.strip() for u in open("/tmp/wx/mech/urls.txt") if u.strip()]
for i, u in enumerate(urls, 1):
    try:
        h = urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": UA}), timeout=30).read().decode("utf-8", "replace")
    except Exception as e:
        out.append({"i": i, "url": u, "error": repr(e)[:120]}); print(i, "ERR", e); continue
    if "环境异常" in h or "完成验证" in h:
        out.append({"i": i, "url": u, "error": "challenge"}); print(i, "CHALLENGE — stopping"); break
    t = re.search(r'property="og:title"[^>]+content="([^"]+)"', h)
    acct = re.search(r'var nickname = htmlDecode\("([^"]*)"\)|id="js_name">\s*([^<]+)<', h)
    ct = re.search(r'var ct = "(\d+)"', h)
    m = re.search(r'id="js_content"[^>]*>(.*?)</div>\s*<script', h, re.S)
    txt = re.sub(r"\n\s*\n+", "\n", html.unescape(re.sub(r"<[^>]+>", "\n", m.group(1)))).strip() if m else ""
    imgs = re.findall(r'data-src="(https://mmbiz\.qpic\.cn/[^"]+)"', h)
    rec = {"i": i, "url": u, "title": html.unescape(t.group(1)) if t else "", "account": (acct.group(1) or acct.group(2) or "").strip() if acct else "",
           "date": time.strftime("%Y-%m-%d", time.localtime(int(ct.group(1)))) if ct else "", "text": txt, "images": imgs}
    out.append(rec); print(i, rec["date"], rec["account"][:8], len(txt), len(imgs), rec["title"][:50], flush=True)
    time.sleep(3 + random.uniform(0, 3))
json.dump(out, open("/tmp/wx/mech/articles.json", "w"), ensure_ascii=False)
