# Quality image: Great Expectations 1.23.2 reading the silver build file through DuckDB 1.5.6 (the engine that wrote it)
# and duckdb-engine. Kept apart from the analytics image so dbt does not carry pandas, SciPy and Altair.
# The base image is pinned by digest and the wheels by hash; nothing is fetched at validation time.
# hai names the services/hai folder, which every build of this image passes as a named build context (infra/services/images.json build_contexts).
# A named build context replaces the stage of the same name, so this stage only declares the name that COPY --from=hai reads; its base is the pinned
# base of the next stage.
FROM dhi.io/golang:1.27-dev@sha256:9a8a57d2e4e8b8539d502f819a8fd9d2827b2fe9da344b0d9a10ecff708165cf AS hai

FROM dhi.io/golang:1.27-dev@sha256:9a8a57d2e4e8b8539d502f819a8fd9d2827b2fe9da344b0d9a10ecff708165cf AS deadline
COPY --from=hai deadline_run.go /src/deadline_run.go
COPY --from=hai subreaper_exec.go /src/subreaper_exec.go
WORKDIR /src
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /deadline_run deadline_run.go \
    && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /subreaper_exec subreaper_exec.go

FROM dhi.io/python:3.12-dev@sha256:696f343916948987f54df49ca17540090e455018d0f66a7d7f0d3fbcfeccf6c7 AS build

COPY requirements.txt /opt/quality/requirements.txt
RUN python -m venv /opt/venv \
    && /opt/venv/bin/pip install --no-cache-dir --require-hashes --only-binary=:all: -r /opt/quality/requirements.txt
RUN install -d -o 10003 -g 10003 /opt/quality_home

FROM dhi.io/python:3.12@sha256:f15f781e36b500ea418b45873c1b93327b3adbea5b3e38abbe3987c9fd75ec27

COPY --from=build /opt/venv /opt/venv
COPY --from=build /opt/quality /opt/quality
COPY --from=build --chown=10003:10003 /opt/quality_home /opt/quality_home

ENV PATH=/opt/venv/bin:${PATH} HOME=/opt/quality_home
# Great Expectations sends no usage data.
ENV GX_ANALYTICS_ENABLED=false

# Run as an unprivileged user; the code, suites and build file are mounted at run time.
USER 10003
WORKDIR /workspace

# The deadline entrypoint every finite job runs under (D1 section 5 item 1); the label lets the launcher refuse an image without it.
COPY --from=deadline --chmod=0755 /deadline_run /opt/hai/deadline_run
# The helper every task starts the step program through (infra/jobs host.tf task_step_entry): it makes the step the child subreaper of its program.
COPY --from=deadline --chmod=0755 /subreaper_exec /opt/hai/subreaper_exec
# The step program of the job tasks (infra/jobs host.tf task_step_path): the image holds it, so a task never reads it from a code archive. COPY --chmod gives a folder
# it creates the file's mode, and 0555 keeps /opt/hai enterable for the image user.
COPY --from=hai --chmod=0555 task_step.py /opt/hai/task_step.py
# The first program of a reader of a sealed run (Renderer.sealed_reader in orchestration/launcher.py): the image holds it, so no container definition carries program text.
COPY --from=hai --chmod=0555 sealed_check.py /opt/hai/sealed_check.py
LABEL hai.deadline_entrypoint="1" hai.deadline_implementation="go"
