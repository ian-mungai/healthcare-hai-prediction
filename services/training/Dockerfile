# Training image: the model libraries of scripts/training, the MLflow client and DVC 3.67.1 with its S3 remote in its own environment at /opt/dvc.
# The code is not in the image. The first container of the task fetches the run's code archive (fetch_code.py) and links /opt/dvc into it. The step program
# of every task container (task_step.py) is in the image too, from the hai named build context: docker build --build-context hai=services/hai services/training
# The base image is pinned by digest and the wheels by hash. Build for Apple silicon: docker build --platform linux/arm64
# requirements.txt, dvc_requirements.txt and dvc_build_requirements.txt are generated from the lock before each build: .venv/bin/python -m scripts.quality.lock_env images
# (the training and dvc groups of uv.lock; Git ignores the files).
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

# The OpenMP runtime that the XGBoost and scikit-learn wheels load. The hardened image has no package manager, so it is installed here and copied to /opt/gomp.
# hadolint ignore=DL3008
RUN apt-get update \
    && apt-get install --no-install-recommends -y libgomp1 \
    && rm -rf /var/lib/apt/lists/* \
    && install -d /opt/gomp && cp -a /usr/lib/*-linux-gnu/libgomp.so.1* /opt/gomp/

COPY requirements.txt /opt/training/requirements.txt
RUN python -m venv /opt/venv \
    && /opt/venv/bin/pip install --no-cache-dir --require-hashes --only-binary=:all: -r /opt/training/requirements.txt

# The dvc files hold the DVC pins that scripts/quality/install_dvc.py installs. One package, antlr4-python3-runtime, is built from its hashed source archive
# after the hashed build tool is installed, as that script does.
COPY dvc_build_requirements.txt /opt/dvc_build/build_requirements.txt
COPY dvc_requirements.txt /opt/dvc_build/requirements.txt
RUN python -m venv /opt/dvc \
    && /opt/dvc/bin/pip install --no-cache-dir --require-hashes -r /opt/dvc_build/build_requirements.txt \
    && /opt/dvc/bin/pip install --no-cache-dir --require-hashes --no-build-isolation -r /opt/dvc_build/requirements.txt

# COPY --chmod gives the folder it creates the file's mode, so /opt/hai is made first with search permission for the job user.
RUN install -d -m 0755 /opt/hai
COPY --chmod=0444 fetch_code.py /opt/hai/fetch_code.py
COPY --from=hai --chmod=0444 task_step.py /opt/hai/task_step.py
COPY --from=subreaper --chmod=0755 /subreaper_exec /opt/hai/subreaper_exec
# The command of the Evidently UI restore container (infra/services evidently_ui.tf): the image holds it, so no task definition carries program text.
COPY --from=hai --chmod=0444 evidently_restore.py /opt/hai/evidently_restore.py
RUN install -d -o 10001 -g 10001 /opt/training_home

FROM dhi.io/python:3.12@sha256:f15f781e36b500ea418b45873c1b93327b3adbea5b3e38abbe3987c9fd75ec27

COPY --from=build /opt/gomp /opt/gomp
COPY --from=build /opt/venv /opt/venv
COPY --from=build /opt/training /opt/training
COPY --from=build /opt/dvc /opt/dvc
COPY --from=build /opt/hai /opt/hai
COPY --from=build --chown=10001:10001 /opt/training_home /opt/training_home

ENV PATH=/opt/venv/bin:${PATH} HOME=/opt/training_home LD_LIBRARY_PATH=/opt/gomp
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 MLFLOW_DISABLE_TELEMETRY=true DO_NOT_TRACK=true DVC_NO_ANALYTICS=1

# Run as an unprivileged user. The task definition mounts /workspace and /tmp as the only writable folders.
USER 10001
WORKDIR /workspace
