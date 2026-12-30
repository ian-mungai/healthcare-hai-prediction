# The Airflow image of the orchestration stack: the official apache/airflow 3.4.1 (Python 3.13) image pinned by digest, plus the deadline
# entrypoint of every finite job, the package versions of config/orchestration/platform.json (airflow.upgrades) and its two labels. Nothing else is installed. The offline
# check (scripts/orchestration/offline_checks.py) compares every distribution in the built image with constraints-3.13.txt, which it generates from the orchestration group of
# uv.lock (Git ignores that file), and the image's layers with this file. The entrypoint is the static Go program services/hai/deadline_run.go (standard library only), built here in a
# pinned golang stage (the hardened dhi.io/golang -dev image), as services/lakehouse/polaris_admin/Dockerfile does for the Polaris admin tool.
#
# Build once from the repository root, after `.venv/bin/python -m scripts.quality.lock_env images` has written upgrades.txt from uv.lock, with the base and builder images present (the digests below). The golang builder comes from dhi.io, which refuses an
# anonymous pull: first run the dhi.io sign-in line of `.venv/bin/python -m scripts.infrastructure.push_images plan`, which reads the read-only token from Secrets Manager.
#   docker build --tag hai-airflow:3.4.1-python3.13 --build-context hai=services/hai services/orchestration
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

FROM apache/airflow@sha256:027275fd9c9e4a646b4a91e1b2a0cf4cf3bf04b3c6a7f22e7894f1d04ede55f7
COPY --from=deadline --chmod=0755 /deadline_run /opt/hai/deadline_run
# The helper every task starts the step program through (infra/jobs host.tf task_step_entry): it makes the step the child subreaper of its program.
COPY --from=deadline --chmod=0755 /subreaper_exec /opt/hai/subreaper_exec
# The packages whose version in the base image has a known vulnerability, each pinned by hash. pip check fails the build when another package does not accept a new version.
COPY upgrades.txt /opt/hai/upgrades.txt
RUN python -m pip install --no-cache-dir --no-deps --require-hashes --only-binary=:all: -r /opt/hai/upgrades.txt && python -m pip check
LABEL hai.deadline_entrypoint="1" hai.deadline_implementation="go"
