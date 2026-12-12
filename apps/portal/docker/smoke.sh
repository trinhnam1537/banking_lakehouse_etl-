#!/bin/bash
# Chay thu image khong can AWS: ca hai cach chon giao dien deu len, cong cong khai tu choi khi chua dang nhap,
# cong noi bo mo duoc nhung khong duyet duoc mo hinh.   smoke.sh <image>
set -euo pipefail
IMG=$1
trap 'docker rm -f portal-smoke >/dev/null 2>&1 || true' EXIT

wait_ok() { for _ in $(seq 60); do curl -fsS -o /dev/null "$1" 2>/dev/null && return 0; sleep 2; done
            echo "khong tra loi: $1"; docker logs portal-smoke | tail -40; return 1; }
same() { [ "$2" = "$3" ] || { echo "SAI $1: co '$2', can '$3'"; docker logs portal-smoke | tail -40; exit 1; }; echo "ok  $1"; }
code() { curl -s -o /dev/null -w '%{http_code}' "$@"; }

for ui in streamlit web; do
  docker rm -f portal-smoke >/dev/null 2>&1 || true
  docker run -d --name portal-smoke -p 127.0.0.1:8501:8501 -p 127.0.0.1:8502:8502 -e AWS_EC2_METADATA_DISABLED=true \
    -e FINGRAPH_UI=$ui -e FINGRAPH_INTERNAL_PORT=8502 -e FINGRAPH_AUTH_REQUIRED=1 \
    -e ANALYST_ROLE_ARN=arn:aws:iam::000000000000:role/smoke -e MLOPS_ROLE_ARN=arn:aws:iam::000000000000:role/smoke "$IMG" >/dev/null
  if [ $ui = web ]; then web=8501; st=8502; else web=8502; st=8501; fi
  wait_ok "http://127.0.0.1:$web/healthz"
  wait_ok "http://127.0.0.1:$st/_stcore/health"
  same "$ui: healthcheck" "$(docker exec portal-smoke python apps/portal/docker/healthcheck.py && echo 0)" 0
  same "$ui: trang React" "$(curl -s "http://127.0.0.1:$web/" | grep -c '<div id="root">')" 1
  if [ $ui = web ]; then
    same "$ui: cong cong khai chua cau hinh dang nhap thi khong mo du lieu" "$(code http://127.0.0.1:8501/api/me)" 503
  else
    same "$ui: cong noi bo mo duoc" "$(code http://127.0.0.1:8502/api/me)" 200
    same "$ui: cong noi bo khong duyet duoc" "$(curl -s http://127.0.0.1:8502/api/me | grep -o '"can_approve":[a-z]*')" '"can_approve":false'
  fi
done
