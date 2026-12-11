# FinGraph Portal: image chay tren EC2 portal (repo ha tang modules/portal). Build tu GOC repo:
#   docker buildx build --platform linux/arm64 -f apps/portal/docker/Dockerfile -t portal:dev .
# Giao dien React: ket qua build la file tinh, khong phu thuoc kien truc may nen build bang may goc (khong qua QEMU)
FROM --platform=$BUILDPLATFORM node:22-slim AS ui
WORKDIR /ui
COPY apps/web/ui/package.json apps/web/ui/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY apps/web/ui ./
RUN npm run build

FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 \
    STREAMLIT_SERVER_HEADLESS=true STREAMLIT_BROWSER_GATHER_USAGE_STATS=false STREAMLIT_CLIENT_TOOLBAR_MODE=minimal \
    STREAMLIT_SERVER_ADDRESS=0.0.0.0 \
    FINGRAPH_PERSONAS=analyst FINGRAPH_PROVIDER=bedrock-runtime AWS_DEFAULT_REGION=ap-southeast-1

WORKDIR /app
COPY apps/portal/requirements.txt /tmp/req.txt
COPY apps/web/requirements.txt /tmp/req-web.txt
RUN pip install -r /tmp/req.txt -r /tmp/req-web.txt && useradd -m -u 10001 portal

# Chi code + du lieu tinh can cho portal (danh muc ontology, catalog agent, registry / bao cao da commit)
COPY --chown=portal apps ./apps
COPY --chown=portal --from=ui /ui/dist ./apps/web/ui/dist
COPY --chown=portal agent ./agent
COPY --chown=portal recsys ./recsys
COPY --chown=portal transforms/__init__.py ./transforms/__init__.py
COPY --chown=portal transforms/onto ./transforms/onto
COPY --chown=portal apps/portal/docker/entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh && mkdir -p /app/recsys/v2/events && chown portal /app/recsys/v2/events

ARG GIT_SHA=dev
ENV FINGRAPH_RELEASE=${GIT_SHA}
USER portal
EXPOSE 8501 8502
HEALTHCHECK --interval=30s --timeout=5s --start-period=40s --retries=3 \
  CMD python apps/portal/docker/healthcheck.py
ENTRYPOINT ["/entrypoint.sh"]
