"""Phiên AWS của recsys: máy cá nhân dùng profile persona; trong container dùng thẳng role của task (không có profile)."""

from __future__ import annotations

import os
from typing import Optional

REGION = "ap-southeast-1"


def session(profile: Optional[str] = None, region: str = REGION):
    """FINGRAPH_TASK_ROLE=1 -> bỏ qua tên profile, lấy credential mặc định (role ECS task)."""
    import boto3

    if os.environ.get("FINGRAPH_TASK_ROLE") == "1":
        return boto3.Session(region_name=region)
    return boto3.Session(profile_name=profile or os.environ.get("AWS_PROFILE"), region_name=region)
