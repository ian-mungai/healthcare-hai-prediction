# Streamlit page image: the thin client of the model API and of Prometheus. Build from the repository root, for Apple silicon:
#   docker build --platform linux/arm64 -f services/streamlit/Dockerfile .
# services/streamlit/requirements.txt is generated from the lock before each build: .venv/bin/python -m scripts.quality.lock_env images (the streamlit group of uv.lock; Git ignores the file).
# The base image is pinned by digest and the wheels by hash; nothing is fetched at run time. The image holds only the files the page imports: no model, no feature
# store code and no lake access. It runs as an unprivileged user on a read-only root file system with a temporary folder mounted at /tmp.
# Hardened runtime: no shell, package manager or useradd. The -dev stage builds the environment; only the result is copied into the hardened image.
FROM dhi.io/python:3.13-dev@sha256:18f6171c15cd8c20ee977114a210b65d699485d62f5b63961a96b8f8f44bd647 AS build

COPY services/streamlit/requirements.txt /opt/streamlit_app/requirements.txt
RUN python -m venv /opt/venv \
    && /opt/venv/bin/pip install --no-cache-dir --require-hashes --only-binary=:all: -r /opt/streamlit_app/requirements.txt

RUN install -d -o 10020 -g 10020 /opt/streamlit_home
WORKDIR /app

COPY --chmod=0444 scripts/streamlit_app/__init__.py scripts/streamlit_app/app.py scripts/streamlit_app/client.py scripts/streamlit_app/ops.py scripts/streamlit_app/view.py /app/scripts/streamlit_app/
COPY --chmod=0444 scripts/metrics_push.py /app/scripts/
COPY --chmod=0444 services/streamlit/config.toml /app/.streamlit/config.toml

# COPY --chmod=0444 also gives the folders it creates mode 0444 (seen with Docker 29), which a non-root user cannot enter: make every folder under /app readable and enterable.
RUN find /app -type d -exec chmod 0555 {} +

FROM dhi.io/python:3.13@sha256:dd7871e56817ec948b89d0edaaf07baefa25dfa81d234552dc59f8b49dec9151

COPY --from=build /opt/venv /opt/venv
COPY --from=build /opt/streamlit_app /opt/streamlit_app
COPY --from=build --chown=10020:10020 /opt/streamlit_home /opt/streamlit_home
COPY --from=build /app /app
ENV PATH=/opt/venv/bin:${PATH} PYTHONPATH=/app HOME=/opt/streamlit_home PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
USER 10020
ENTRYPOINT ["streamlit", "run", "scripts/streamlit_app/app.py"]
