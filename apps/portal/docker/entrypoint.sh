#!/bin/sh
# Profile AWS trong container: credential lay tu role EC2 (IMDSv2, hop 2) roi assume role hep tung viec.
# Chi persona trong FINGRAPH_PERSONAS duoc cau hinh; role may chi duoc phep assume dung cac role do (IAM).
#
# Mot image, hai giao dien. FINGRAPH_UI chon cai nao o cong 8501 (link cong khai, bat dang nhap):
#   streamlit (mac dinh) | web (React + FastAPI)
# Dat FINGRAPH_INTERNAL_PORT thi giao dien con lai chay o cong do, KHONG dang nhap: may chu chi duoc mo cong nay o
# 127.0.0.1 (vao bang SSM port forward, IAM la cua kiem soat).
set -eu
mkdir -p "$HOME/.aws"
: > "$HOME/.aws/config"
profile() {
  printf '[profile %s]\nrole_arn = %s\ncredential_source = Ec2InstanceMetadata\nregion = %s\n' \
    "$1" "$2" "$AWS_DEFAULT_REGION" >> "$HOME/.aws/config"
}
if [ -n "${ANALYST_ROLE_ARN:-}" ]; then
  profile "${FINGRAPH_PROFILE_ANALYST:-fg-analyst-mcp}" "$ANALYST_ROLE_ARN"
fi
# Role chi doc so lieu van hanh (trang Van hanh he thong)
if [ -n "${OPS_ROLE_ARN:-}" ]; then
  export FINGRAPH_PROFILE_OPS=fg-ops
  profile fg-ops "$OPS_ROLE_ARN"
fi
# Role duyet mo hinh: chi doc bao cao va khoi dong vong MLOps (app web, nhom data-platform)
if [ -n "${MLOPS_ROLE_ARN:-}" ]; then
  export FINGRAPH_PROFILE_MLOPS=fg-mlops
  profile fg-mlops "$MLOPS_ROLE_ARN"
fi

run_streamlit() { exec streamlit run apps/portal/app.py --server.port "$1"; }
# keep-alive dai hon CloudFront (60 s): ngan hon thi thinh thoang CloudFront gui vao ket noi vua dong va tra 502
run_web() { exec uvicorn apps.web.main:app --host 0.0.0.0 --port "$1" --timeout-keep-alive 75 --no-server-header --no-access-log; }

case "${FINGRAPH_UI:-streamlit}" in
  web) main=run_web; other=run_streamlit ;;
  *)   main=run_streamlit; other=run_web ;;
esac

if [ -n "${FINGRAPH_INTERNAL_PORT:-}" ]; then
  (
    unset FINGRAPH_AUTH_REQUIRED STREAMLIT_BROWSER_SERVER_ADDRESS
    export FINGRAPH_INTERNAL=1
    while true; do
      ("$other" "$FINGRAPH_INTERNAL_PORT") || true
      echo "[entrypoint] giao dien noi bo dung, chay lai sau 10 giay"
      sleep 10
    done
  ) &
fi
"$main" 8501
