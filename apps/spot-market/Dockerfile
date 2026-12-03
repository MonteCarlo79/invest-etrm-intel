FROM python:3.11-slim

WORKDIR /app

# starlette pinned: streamlit 1.58's gzip middleware 500s on /media (st.pyplot/st.image
# charts) with starlette 1.4.0 and >=1.8 — verified 2026-11-21 (live image had 1.10.0).
RUN pip install --no-cache-dir \
    "streamlit==1.58.0" \
    "starlette==1.3.1" \
    "plotly==6.0.1" \
    "streamlit-echarts==0.7.0" \
    pandas \
    "psycopg2-binary==2.9.10" \
    "sqlalchemy>=2.0" \
    matplotlib \
    numpy \
    "python-dotenv==1.0.1" \
    "requests==2.32.3" \
    "anthropic[bedrock]>=0.40" \
    boto3 \
    pdfplumber \
    python-pptx \
    python-docx \
    xlrd \
    openpyxl \
    "statsmodels>=0.14" \
    "beautifulsoup4>=4.12" \
    "reportlab>=4.0" \
    "apscheduler>=3.10" \
    "pymupdf>=1.24" \
    "fastembed>=0.3"

# Install CJK font AFTER matplotlib so the font cache is rebuilt with it present.
# fonts-noto-cjk provides "Noto Sans CJK SC" used by chart_geo_map for Chinese titles.
RUN apt-get update && apt-get install -y --no-install-recommends \
        fonts-noto-cjk \
    && rm -rf /var/lib/apt/lists/* \
    && python -c "import matplotlib.font_manager as _fm; _fm.fontManager = _fm.FontManager(); print('matplotlib font cache rebuilt')"

# App + all service dependencies
COPY shared/                            ./shared/
COPY apps/spot-market/                  ./apps/spot-market/
COPY services/spot_ingest/              ./services/spot_ingest/
COPY services/spot_mcp/                 ./services/spot_mcp/
COPY services/knowledge_pool/           ./services/knowledge_pool/
COPY services/market_fundamentals/      ./services/market_fundamentals/
COPY services/province_fundamentals/    ./services/province_fundamentals/
COPY services/common/                   ./services/common/
COPY services/exchange_reports/         ./services/exchange_reports/
COPY services/interconnector/           ./services/interconnector/
# interconnector forecast -> libs.curves.curve -> libs.positions.conventions (libs/ is a namespace pkg)
COPY libs/curves/                       ./libs/curves/
COPY libs/positions/                    ./libs/positions/
COPY assets/geo/                        ./assets/geo/
COPY knowledge/interconnectors/         ./knowledge/interconnectors/
COPY knowledge/agents/ ./knowledge/agents/
COPY apps/spot-watcher/                 ./apps/spot-watcher/
# data/market-fundamentals/ omitted — ECS reads from S3, not local folder

ENV PYTHONPATH=/app

EXPOSE 8505

CMD ["streamlit", "run", "apps/spot-market/app.py", \
     "--server.port=8505", \
     "--server.address=0.0.0.0", \
     "--server.baseUrlPath=spot-markets", \
     "--server.enableCORS=false", \
     "--server.enableXsrfProtection=false", \
     "--server.headless=true", \
     "--server.fileWatcherType=none"]
