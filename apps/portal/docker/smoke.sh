#!/bin/bash
# Chay thu image khong can AWS: app len, healthcheck dung, trang React tra ve, chua cau hinh dang nhap thi khong mo du lieu.
#   smoke.sh <image>
set -euo pipefail
IMG=$1
trap 'docker rm -f portal-smoke >/dev/null 2>&1 || true' EXIT

wait_ok() { for _ in $(seq 60); do curl -fsS -o /dev/null "$1" 2>/dev/null && return 0; sleep 2; done
            echo "khong tra loi: $1"; docker logs portal-smoke | tail -40; return 1; }
same() { [ "$2" = "$3" ] || { echo "SAI $1: co '$2', can '$3'"; docker logs portal-smoke | tail -40; exit 1; }; echo "ok  $1"; }
code() { curl -s -o /dev/null -w '%{http_code}' "$@"; }

docker rm -f portal-smoke >/dev/null 2>&1 || true
docker run -d --name portal-smoke -p 127.0.0.1:8501:8501 -e AWS_EC2_METADATA_DISABLED=true -e FINGRAPH_AUTH_REQUIRED=1 \
  -e ANALYST_ROLE_ARN=arn:aws:iam::000000000000:role/smoke -e MLOPS_ROLE_ARN=arn:aws:iam::000000000000:role/smoke \
  -e CUSTOMER_ROLES=2=arn:aws:iam::000000000000:role/smoke "$IMG" >/dev/null
wait_ok "http://127.0.0.1:8501/healthz"
same "healthcheck" "$(docker exec portal-smoke python apps/portal/docker/healthcheck.py && echo 0)" 0
same "trang React" "$(curl -s "http://127.0.0.1:8501/" | grep -c '<div id="root">')" 1
same "chua cau hinh dang nhap thi khong mo du lieu" "$(code http://127.0.0.1:8501/api/me)" 503
same "tai lieu cho tro ly su dung" "$(docker exec portal-smoke python -c 'from apps.web import help as H; i = H.index(); print(len(i.docs) > 300 and any(d["path"] == "etl/WORKSPACE-APP.md" for d in i.docs))')" True
same "khong con Streamlit" "$(docker exec portal-smoke python -c 'import importlib.util as u; print(u.find_spec("streamlit") is None)')" True
same "profile role khach" "$(docker exec portal-smoke sh -c 'grep -c fg-customer-2 $HOME/.aws/config')" 1
same "Claude CLI chay duoc duoi user portal" "$(docker exec portal-smoke sh -c 'claude --version >/dev/null && echo ok')" ok
same "khong token thi tro ly dung Bedrock" "$(docker exec portal-smoke python -c 'from apps.web import assistant as A; print(A.pick_provider())' | tail -1)" bedrock-runtime   # dòng cuối: trước đó là log "khong doc duoc token"
