# Feature store image: Feast 0.67.0 with the DuckDB offline store (DuckDB 1.5.6), PyIceberg 0.12.0 reading the Iceberg features
# namespace and the Redis online store (redis-py 7.4.1, hiredis 3.4.2). The `aws` extra only brings boto3 for the S3 registry.
# The base image is pinned by digest and the wheels by hash; nothing is fetched at run time. Feast sends no usage data.
# Build for Apple silicon: docker build --platform linux/arm64
# requirements.txt is generated from the lock before each build: .venv/bin/python -m scripts.quality.lock_env images (the feature_store group of uv.lock; Git ignores the file).
# hai names the services/hai folder, which every build of this image passes as a named build context (infra/services/images.json build_contexts).
# A named build context replaces the stage of the same name, so this stage only declares the name that COPY --from=hai reads; its base is the pinned
# base of the next stage.
FROM dhi.io/golang:1.25-dev@sha256:e9446ede55f486a9afef4990c3a96419b080a80ec246dbc56f0beda5da8cf41e AS hai

FROM dhi.io/golang:1.25-dev@sha256:e9446ede55f486a9afef4990c3a96419b080a80ec246dbc56f0beda5da8cf41e AS deadline
COPY --from=hai deadline_run.go /src/deadline_run.go
COPY --from=hai subreaper_exec.go /src/subreaper_exec.go
WORKDIR /src
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /deadline_run deadline_run.go \
    && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /subreaper_exec subreaper_exec.go

FROM dhi.io/python:3.12-dev@sha256:696f343916948987f54df49ca17540090e455018d0f66a7d7f0d3fbcfeccf6c7 AS build

COPY requirements.txt /opt/feature_store/requirements.txt
RUN python -m venv /opt/venv \
    && /opt/venv/bin/pip install --no-cache-dir --require-hashes --only-binary=:all: -r /opt/feature_store/requirements.txt
RUN install -d -o 10004 -g 10004 /opt/feature_store_home

FROM dhi.io/python:3.12@sha256:f15f781e36b500ea418b45873c1b93327b3adbea5b3e38abbe3987c9fd75ec27

COPY --from=build /opt/venv /opt/venv
COPY --from=build /opt/feature_store /opt/feature_store
COPY --from=build --chown=10004:10004 /opt/feature_store_home /opt/feature_store_home

ENV PATH=/opt/venv/bin:${PATH} HOME=/opt/feature_store_home
# The code, the Feast repository and the contracts are mounted read-only at run time, so Python writes no bytecode there.
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1

# Run as an unprivileged user; the run folder is the only writable mount.
USER 10004
WORKDIR /workspace

# The deadline entrypoint every finite job runs under (D1 section 5 item 1); the label lets the launcher refuse an image without it.
COPY --from=deadline --chmod=0755 /deadline_run /opt/hai/deadline_run
# The helper every task starts the step program through (infra/jobs host.tf task_step_entry): it makes the step the child subreaper of its program.
COPY --from=deadline --chmod=0755 /subreaper_exec /opt/hai/subreaper_exec
# The step program of the job tasks (infra/jobs host.tf task_step_path): the image holds it, so a task never reads it from a code archive. COPY --chmod gives a folder
# it creates the file's mode, and 0555 keeps /opt/hai enterable for the image user.
COPY --from=hai --chmod=0555 task_step.py /opt/hai/task_step.py
LABEL hai.deadline_entrypoint="1" hai.deadline_implementation="go"
