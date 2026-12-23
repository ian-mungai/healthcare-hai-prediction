# MLflow tracking server image: MLflow 3.18.0 with the PostgreSQL driver for the backend store and boto3 for the S3 artifact destination.
# The base image is pinned by digest and the wheels by hash; nothing is fetched at run time. Telemetry stays off.
# Build for Apple silicon: docker build --platform linux/arm64
# requirements.txt is generated from the lock before each build: .venv/bin/python -m scripts.quality.lock_env images (the mlflow group of uv.lock; Git ignores the file).
FROM dhi.io/python:3.13-dev@sha256:18f6171c15cd8c20ee977114a210b65d699485d62f5b63961a96b8f8f44bd647 AS build

COPY requirements.txt /opt/mlflow/requirements.txt
RUN python -m venv /opt/venv \
    && /opt/venv/bin/pip install --no-cache-dir --require-hashes --only-binary=:all: -r /opt/mlflow/requirements.txt

RUN install -d -o 10005 -g 10005 /opt/mlflow_home

FROM dhi.io/python:3.13@sha256:dd7871e56817ec948b89d0edaaf07baefa25dfa81d234552dc59f8b49dec9151

COPY --from=build /opt/venv /opt/venv
COPY --from=build --chown=10005:10005 /opt/mlflow_home /opt/mlflow_home
COPY requirements.txt /opt/mlflow/requirements.txt
COPY --chmod=0444 start_server.py /opt/mlflow/start_server.py
COPY --chmod=0444 schema_check.py /opt/mlflow/schema_check.py

ENV PATH=/opt/venv/bin:${PATH} HOME=/opt/mlflow_home
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 MLFLOW_DISABLE_TELEMETRY=true DO_NOT_TRACK=true

# schema_check.py refuses to start the server over a database whose schema revision is not the head of this MLflow, so a start never migrates a database.
# Run as an unprivileged user. The task definition runs /opt/mlflow/start_server.py with the server options, a read-only root and a temporary /tmp.
# The script starts the server with basic authentication and no default permission.
USER 10005
WORKDIR /opt/mlflow
EXPOSE 5100
