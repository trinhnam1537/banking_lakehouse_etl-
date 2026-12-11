# FinGraph recsys: image chay vong MLOps hang tuan tren ECS Fargate (repo ha tang modules/recsys_train). Build tu GOC repo:
#   docker build -f recsys/docker/Dockerfile -t recsys:dev .
FROM python:3.11-slim

# Mo hinh KHONG nam trong image: registry tai tu S3 luc chay. FINGRAPH_TASK_ROLE: dung role cua task, khong dung profile.
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 MPLCONFIGDIR=/tmp/mpl \
    FINGRAPH_TASK_ROLE=1 AWS_DEFAULT_REGION=ap-southeast-1

RUN apt-get update && apt-get install -y --no-install-recommends libgomp1 && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY recsys/requirements.txt /tmp/req.txt
# torch (ban CPU): goi y du phong tu do thi tri thuc (recsys/v2/kge.py); thieu thi chi con do pho bien
RUN pip install torch --index-url https://download.pytorch.org/whl/cpu && pip install -r /tmp/req.txt && useradd -m -u 10001 recsys && chown recsys /app

COPY --chown=recsys agent ./agent
COPY --chown=recsys recsys ./recsys
COPY --chown=recsys transforms/__init__.py transforms/common.py ./transforms/
COPY --chown=recsys transforms/onto ./transforms/onto
COPY --chown=recsys transforms/pretrain ./transforms/pretrain

ARG GIT_SHA=dev
ENV FINGRAPH_RELEASE=${GIT_SHA}
USER recsys
ENTRYPOINT ["python", "-m", "recsys.v2.pipeline"]
