# Drift image: Evidently 0.7.23, DuckDB 1.5.6 and jsonschema 4.26.0 with their transitive packages, for the check container of the drift task.
# The code is not in the image. The first container of the task fetches the run's code archive and the check phase runs from it (monitoring/aws_run.py). The step
# program of every task container (task_step.py) is in the image, from the hai named build context: docker build --build-context hai=services/hai services/drift
# The base image is pinned by digest and the wheels by hash, and Evidently sends no usage data. Build for Apple silicon: docker build --platform linux/arm64
# requirements.txt is generated from the lock before each build: .venv/bin/python -m scripts.quality.lock_env images (the drift group of uv.lock; Git ignores the file).
# hai names the services/hai folder, which every build of this image passes as a named build context (infra/services/images.json build_contexts).
# A named build context replaces the stage of the same name, so this stage only declares the name that COPY --from=hai reads; its base is the pinned
# base of the next stage.
FROM dhi.io/python:3.12-dev@sha256:696f343916948987f54df49ca17540090e455018d0f66a7d7f0d3fbcfeccf6c7 AS hai

# The helper every task starts the step program through (infra/jobs host.tf task_step_entry): it makes the step the child subreaper of its program. It is the
# static Go program services/hai/subreaper_exec.go (standard library only), built in the pinned golang stage with the flags of deadline_run in the other images.
FROM dhi.io/golang:1.27-dev@sha256:9a8a57d2e4e8b8539d502f819a8fd9d2827b2fe9da344b0d9a10ecff708165cf AS subreaper
COPY --from=hai subreaper_exec.go /src/subreaper_exec.go
WORKDIR /src
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /subreaper_exec subreaper_exec.go

FROM dhi.io/python:3.12-dev@sha256:696f343916948987f54df49ca17540090e455018d0f66a7d7f0d3fbcfeccf6c7 AS build

COPY requirements.txt /opt/drift/requirements.txt
RUN python -m venv /opt/venv \
    && /opt/venv/bin/pip install --no-cache-dir --require-hashes --only-binary=:all: -r /opt/drift/requirements.txt
# COPY --chmod gives the folder it creates the file's mode, so /opt/hai is made first with search permission for the job user.
RUN install -d -o 10001 -g 10001 /opt/drift_home \
    && install -d -m 0755 /opt/hai
COPY --from=hai --chmod=0444 task_step.py /opt/hai/task_step.py
COPY --from=subreaper --chmod=0755 /subreaper_exec /opt/hai/subreaper_exec

FROM dhi.io/python:3.12@sha256:f15f781e36b500ea418b45873c1b93327b3adbea5b3e38abbe3987c9fd75ec27

COPY --from=build /opt/venv /opt/venv
COPY --from=build /opt/drift /opt/drift
COPY --from=build /opt/hai /opt/hai
COPY --from=build --chown=10001:10001 /opt/drift_home /opt/drift_home

ENV PATH=/opt/venv/bin:${PATH} HOME=/opt/drift_home
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 DO_NOT_TRACK=1 EVIDENTLY_DISABLE_TELEMETRY=1

# Run as an unprivileged user. The task definition mounts /workspace and /tmp as the only writable folders.
USER 10001
WORKDIR /workspace
