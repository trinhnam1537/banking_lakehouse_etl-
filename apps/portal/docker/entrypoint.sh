#!/bin/sh
# Profile AWS trong container: credential lay tu role EC2 (IMDSv2, hop 2) roi assume role hep tung viec.
# Mot app duy nhat (React + FastAPI) o cong 8501, bat dang nhap Cognito; che do (khach / nhan vien / data-platform) theo nhom.
# Role data engineer KHONG co profile: app tu assume kem session policy chi doc (DE_ROLE_ARN, apps/web/platform.py).
# Bien FINGRAPH_UI / FINGRAPH_INTERNAL_PORT cu (thoi con Streamlit) duoc bo qua.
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
# Role chi doc so lieu van hanh (trang Giam sat)
if [ -n "${OPS_ROLE_ARN:-}" ]; then
  export FINGRAPH_PROFILE_OPS=fg-ops
  profile fg-ops "$OPS_ROLE_ARN"
fi
# Role duyet mo hinh: chi doc bao cao va khoi dong vong MLOps (nhom data-platform)
if [ -n "${MLOPS_ROLE_ARN:-}" ]; then
  export FINGRAPH_PROFILE_MLOPS=fg-mlops
  profile fg-mlops "$MLOPS_ROLE_ARN"
fi
# Che do khach: moi khach mot role co filter dong Lake Formation. CUSTOMER_ROLES="2=arn:...:role/...-customer-client-2,..."
if [ -n "${CUSTOMER_ROLES:-}" ]; then
  map=""
  for pair in $(echo "$CUSTOMER_ROLES" | tr ',' ' '); do
    cid=${pair%%=*}; arn=${pair#*=}
    profile "fg-customer-$cid" "$arn"
    map="${map:+$map,}$cid=fg-customer-$cid"
  done
  export FINGRAPH_CUSTOMER_PROFILES="$map"
fi

# keep-alive dai hon CloudFront (60 s): ngan hon thi thinh thoang CloudFront gui vao ket noi vua dong va tra 502
exec uvicorn apps.web.main:app --host 0.0.0.0 --port 8501 --timeout-keep-alive 75 --no-server-header --no-access-log
