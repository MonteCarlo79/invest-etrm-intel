FROM python:3.13-slim

ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1
ENV PYTHONPATH=/app

WORKDIR /app

COPY apps/hermes-service/requirements.txt /tmp/requirements.txt
# China-egress builds: PyPI direct is unreliable from CN networks; Tsinghua mirror
ENV PIP_INDEX_URL=https://pypi.tuna.tsinghua.edu.cn/simple
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# Chromium for services/common/render_fetch.py (Aliyun-WAF-gated sources like bjx)
# npmmirror hosts the playwright binaries (playwright CDN is blocked from CN egress)
ENV PLAYWRIGHT_DOWNLOAD_HOST=https://registry.npmmirror.com/-/binary/playwright
RUN playwright install --with-deps chromium

# CJK font for matplotlib Chinese labels
RUN apt-get update && apt-get install -y --no-install-recommends fontconfig fonts-noto-cjk fonts-wqy-microhei \
    && fc-cache -fv && rm -rf /var/lib/apt/lists/*

# ── Agent Reach — internet capabilities ──────────────────────────────────────
# System deps: curl (Jina Reader), gh CLI (GitHub), Node.js+npm (mcporter/Exa)
RUN apt-get update && apt-get install -y --no-install-recommends curl ca-certificates gnupg \
    && mkdir -p /etc/apt/keyrings \
    && curl -fsSL https://cli.github.com/packages/githubcli-archive-keyring.gpg \
       | dd of=/etc/apt/keyrings/githubcli-archive-keyring.gpg \
    && echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/githubcli-archive-keyring.gpg] https://cli.github.com/packages stable main" \
       > /etc/apt/sources.list.d/github-cli.list \
    && curl -fsSL https://deb.nodesource.com/setup_22.x | bash - \
    && apt-get install -y --no-install-recommends gh nodejs \
    && rm -rf /var/lib/apt/lists/*

# Install agent-reach Python package (includes yt-dlp, feedparser)
# Vendored in-repo: github.com archive download is blocked from CN build networks
COPY vendor/agent-reach /tmp/agent-reach
RUN pip install --no-cache-dir /tmp/agent-reach

# Install mcporter (Exa search MCP bridge) and bili-cli
RUN npm install -g mcporter bili-cli 2>/dev/null || true

# Bootstrap zero-config channels (web/YouTube/GitHub/RSS/Exa/V2EX/Bilibili)
# --env=server skips browser/desktop channel installs
RUN agent-reach install --env=server --yes 2>/dev/null || true

# Pre-download embedding model so it's baked into the image (avoids runtime download)
# Non-fatal: if model CDN is unreachable at build time, it will download on first use
RUN python -c "from fastembed import TextEmbedding; list(TextEmbedding('BAAI/bge-small-zh-v1.5').embed(['test']))" || true

# Copy hermes service code and shared modules
COPY services/ /app/services/
# libs/: asset-risk headless agent imports libs.asset_risk (restructure 2026-11-14)
COPY libs/ /app/libs/
COPY shared/ /app/shared/
# Reviewed agent notes read by the headless Trader via shared/agent_notes.py
COPY knowledge/agents/ /app/knowledge/agents/
# Distilled persona profile(s) consumed by shared/persona_profile.py at runtime
COPY skills/colleague/ /app/skills/colleague/

EXPOSE 8000

CMD ["uvicorn", "services.hermes.app:app", "--host", "0.0.0.0", "--port", "8000"]
