# FinGraph app (React + FastAPI, mot giao dien duy nhat): image chay tren EC2 portal (repo ha tang modules/portal). Build tu GOC repo:
#   docker buildx build --platform linux/arm64 -f apps/portal/docker/Dockerfile -t portal:dev .
# Giao dien React: ket qua build la file tinh, khong phu thuoc kien truc may nen build bang may goc (khong qua QEMU)
FROM --platform=$BUILDPLATFORM node:22-slim AS ui
WORKDIR /ui
COPY apps/web/ui/package.json apps/web/ui/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY apps/web/ui ./
RUN npm run build

# Tài liệu cho trợ lý sử dụng (apps/web/help.py): repo fingraph-docs (public), bản main lúc build. ADD một URL tải lại mỗi
# lần build và chỉ dùng cache khi nội dung không đổi, nên image luôn mang tài liệu mới nhất. Bỏ bao-cao (kết quả đánh giá).
FROM --platform=$BUILDPLATFORM node:22-slim AS docs
ADD https://github.com/trinhnam1537/fingraph-docs/archive/refs/heads/main.tar.gz /tmp/docs.tgz
RUN mkdir /docs && tar -xzf /tmp/docs.tgz -C /docs --strip-components=1 && rm -rf /docs/bao-cao \
    && find /docs -type f ! -name "*.md" -delete && test -f /docs/etl/WORKSPACE-APP.md

# Node cho Claude Code CLI (trợ lý chạy bằng gói Claude, apps/web/assistant.py): CÙNG kiến trúc với image cuối (không BUILDPLATFORM)
FROM node:22-slim AS node

FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 \
    FINGRAPH_PERSONAS=analyst FINGRAPH_PROVIDER=auto AWS_DEFAULT_REGION=ap-southeast-1 \
    FINGRAPH_HELP_DOCS=/app/help_docs

WORKDIR /app
COPY apps/portal/requirements.txt /tmp/req.txt
COPY apps/web/requirements.txt /tmp/req-web.txt
RUN pip install -r /tmp/req.txt -r /tmp/req-web.txt && useradd -m -u 10001 portal

# Claude Code CLI, khoá phiên bản (cờ --tools "" / --strict-mcp-config / --setting-sources đã thử ở bản này). Token không nằm
# trong image: app đọc SSM /fingraph/<env>/portal/claude-token lúc chạy; không có token thì trợ lý dùng Bedrock như cũ.
ARG CLAUDE_CODE_VERSION=2.1.330
COPY --from=node /usr/local/bin/node /usr/local/bin/node
COPY --from=node /usr/local/lib/node_modules/npm /usr/local/lib/node_modules/npm
RUN apt-get update && apt-get install -y --no-install-recommends libstdc++6 ca-certificates && rm -rf /var/lib/apt/lists/* \
    && ln -s /usr/local/lib/node_modules/npm/bin/npm-cli.js /usr/local/bin/npm \
    && npm install -g --no-audit --no-fund "@anthropic-ai/claude-code@${CLAUDE_CODE_VERSION}" && npm cache clean --force \
    && claude --version

# Chi code + du lieu tinh can cho portal (danh muc ontology, catalog agent, registry / bao cao da commit)
COPY --chown=portal apps ./apps
COPY --chown=portal --from=ui /ui/dist ./apps/web/ui/dist
COPY --chown=portal agent ./agent
COPY --chown=portal --from=docs /docs ./help_docs
COPY --chown=portal recsys ./recsys
COPY --chown=portal transforms/__init__.py transforms/main.py ./transforms/
COPY --chown=portal transforms/onto ./transforms/onto
# Sửa entry YAML trên app (apps/web/entries.py): bộ kiểm của CI (chỉ cần PyYAML) + bản YAML trên main để so / đồng bộ lại
# sqltemplate: config.py import khi kiem entry jdbc (sql_query); thieu -> 'No module named sourcing.sqltemplate' (12-27)
COPY --chown=portal sourcing/__init__.py sourcing/config.py sourcing/sqltemplate.py ./sourcing/
COPY --chown=portal silver/__init__.py silver/config.py ./silver/
COPY --chown=portal deploy/__init__.py deploy/config_sync.py ./deploy/
COPY --chown=portal sourcing_etl/sources ./sourcing_etl/sources
COPY --chown=portal silver_etl/entries ./silver_etl/entries
# Job streaming: cấu hình YAML + bộ kiểm (apps/web/streamjobs.py hiện / hotfix)
COPY --chown=portal streaming/__init__.py streaming/config.py ./streaming/
COPY --chown=portal streaming_etl/jobs ./streaming_etl/jobs
# Backfill silver trên app (apps/web/backfill.py dùng lại đúng script CLI)
COPY --chown=portal scripts/backfill.py ./scripts/backfill.py
COPY --chown=portal apps/portal/docker/entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh && mkdir -p /app/recsys/v2/events && chown portal /app/recsys/v2/events

ARG GIT_SHA=dev
ENV FINGRAPH_RELEASE=${GIT_SHA}
USER portal
EXPOSE 8501
HEALTHCHECK --interval=30s --timeout=5s --start-period=40s --retries=3 \
  CMD python apps/portal/docker/healthcheck.py
ENTRYPOINT ["/entrypoint.sh"]
