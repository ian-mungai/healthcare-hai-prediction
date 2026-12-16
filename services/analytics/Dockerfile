# Analytics image: DuckDB 1.5.6 (Python package and CLI) with the Iceberg, S3, AWS and UI extensions installed at build time,
# and dbt-core 1.11.15 with the dbt-duckdb 1.11.0 adapter for the staging models.
# The base image is pinned by digest and the wheels by hash; extensions are fetched once here, never at query time.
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

COPY requirements.txt /opt/analytics/requirements.txt
RUN python -m venv /opt/venv \
    && /opt/venv/bin/pip install --no-cache-dir --require-hashes --only-binary=:all: -r /opt/analytics/requirements.txt

# The run 3 publisher task needs boto3, defusedxml and python-dotenv too. They install from their own hash-locked file, read straight from the build
# context, and only when the build asks for them (--build-arg PUBLISHER_DEPENDENCIES=1). An ordinary build needs no such file.
ARG PUBLISHER_DEPENDENCIES=0
RUN --mount=type=bind,source=.,target=/ctx if [ "$PUBLISHER_DEPENDENCIES" = "1" ]; then /opt/venv/bin/pip install --no-cache-dir --require-hashes --only-binary=:all: -r /ctx/requirements.publisher.txt; fi

ENV PATH=/opt/venv/bin:${PATH}
ENV DBT_SEND_ANONYMOUS_USAGE_STATS=false \
    DBT_VERSION_CHECK=false

# Run as an unprivileged user; its home, /opt/analytics_home outside /home, holds the extensions, and the code and AWS profile are mounted at run time.
RUN install -d -o 10002 -g 10002 /opt/analytics_home
USER 10002
RUN HOME=/opt/analytics_home duckdb -c "INSTALL iceberg; INSTALL httpfs; INSTALL avro; INSTALL aws; INSTALL ui;" \
    && HOME=/opt/analytics_home duckdb -c "COPY (SELECT extension_name, extension_version, install_mode FROM duckdb_extensions() WHERE installed AND extension_name IN ('iceberg', 'httpfs', 'avro', 'aws', 'ui') ORDER BY 1) TO '/opt/analytics_home/extensions.csv'" \
    && cat /opt/analytics_home/extensions.csv

# The AWS jobs run as another user with an empty home. They load the same extensions from one shared read-only directory that the profile names.
USER 0
RUN cp -R /opt/analytics_home/.duckdb/extensions /opt/duckdb-extensions \
    && mkdir -p /opt/duckdb \
    && mv /opt/duckdb-extensions /opt/duckdb/extensions \
    && chown -R root:root /opt/duckdb \
    && chmod -R a-w,a+rX /opt/duckdb
USER 10001
RUN HOME=/tmp duckdb -c "SET extension_directory='/opt/duckdb/extensions'; SET autoinstall_known_extensions=false; SET autoload_known_extensions=false; LOAD iceberg; LOAD httpfs; LOAD aws; LOAD avro;"

FROM dhi.io/python:3.12@sha256:f15f781e36b500ea418b45873c1b93327b3adbea5b3e38abbe3987c9fd75ec27

COPY --from=build /opt/venv /opt/venv
COPY --from=build /opt/duckdb /opt/duckdb
COPY --from=build --chown=10002:10002 /opt/analytics_home /opt/analytics_home
COPY --from=build /opt/analytics /opt/analytics
# The UI start program and its relay are python files of the image: the mount check (scripts/quality/container_mounts.py) reads the final stage's COPY lines to find them.
COPY --chown=root:root bronze.sql ui.py ui_relay.py /opt/analytics/

ENV PATH=/opt/venv/bin:${PATH} HOME=/opt/analytics_home
# dbt sends no usage data and makes no version check over the network.
ENV DBT_SEND_ANONYMOUS_USAGE_STATS=false \
    DBT_VERSION_CHECK=false

USER 10002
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
# The first program of the publisher task: it downloads the staged code archive of the run (infra/jobs host.tf stage_fetch_path), so the task needs no other code before it.
COPY --from=hai --chmod=0555 stage_fetch.py /opt/hai/stage_fetch.py
LABEL hai.deadline_entrypoint="1" hai.deadline_implementation="go"
