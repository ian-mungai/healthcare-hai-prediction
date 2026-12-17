# The Airflow image of the orchestration stack: the official apache/airflow 3.4.0 (Python 3.12) image pinned by digest, plus the deadline
# entrypoint of every finite job (D1 section 5 item 1) and its two labels. Nothing is installed: no package, no pip or uv call. The offline
# check (scripts/orchestration/offline_checks.py) compares every distribution in the built image with constraints-3.12.txt, which it generates from the orchestration group of
# uv.lock (Git ignores that file), and the image's layers with this file. The entrypoint is the static Go program services/hai/deadline_run.go (standard library only), built here in a
# pinned golang stage (the hardened dhi.io/golang -dev image), as services/lakehouse/polaris_admin/Dockerfile does for the Polaris admin tool.
#
# Build once from the repository root, with the base and builder images present (the digests below). The golang builder comes from dhi.io, which refuses an
# anonymous pull: first run the dhi.io sign-in line of `.venv/bin/python -m scripts.infrastructure.push_images plan`, which reads the read-only token from Secrets Manager.
#   docker build --tag hai-airflow:3.4.0-python3.12 --build-context hai=services/hai services/orchestration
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

FROM apache/airflow@sha256:818f94affc5bd7ce0be0cc04f2ace09aa8382e65190a73a08881229ff32700cb
COPY --from=deadline --chmod=0755 /deadline_run /opt/hai/deadline_run
# The helper every task starts the step program through (infra/jobs host.tf task_step_entry): it makes the step the child subreaper of its program.
COPY --from=deadline --chmod=0755 /subreaper_exec /opt/hai/subreaper_exec
LABEL hai.deadline_entrypoint="1" hai.deadline_implementation="go"
