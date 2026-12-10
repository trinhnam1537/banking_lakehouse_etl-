#!/bin/sh
# Profile AWS cua persona trong container: credential lay tu role EC2 (IMDSv2, hop 2) roi assume role persona.
# Chi persona trong FINGRAPH_PERSONAS duoc cau hinh; role may chi duoc phep assume dung cac role do (IAM).
set -eu
mkdir -p "$HOME/.aws"
: > "$HOME/.aws/config"
if [ -n "${ANALYST_ROLE_ARN:-}" ]; then
  printf '[profile %s]\nrole_arn = %s\ncredential_source = Ec2InstanceMetadata\nregion = %s\n' \
    "${FINGRAPH_PROFILE_ANALYST:-fg-analyst-mcp}" "$ANALYST_ROLE_ARN" "$AWS_DEFAULT_REGION" >> "$HOME/.aws/config"
fi
# Role chi doc so lieu van hanh (trang Van hanh he thong)
if [ -n "${OPS_ROLE_ARN:-}" ]; then
  export FINGRAPH_PROFILE_OPS=fg-ops
  printf '[profile fg-ops]\nrole_arn = %s\ncredential_source = Ec2InstanceMetadata\nregion = %s\n' \
    "$OPS_ROLE_ARN" "$AWS_DEFAULT_REGION" >> "$HOME/.aws/config"
fi
exec streamlit run apps/portal/app.py
