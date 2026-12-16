# Spark job image for the lakehouse loaders: Java 21, Python 3.12, Spark 4.1.2 and Iceberg 1.11.0.
# Every download is pinned by digest or checksum, so a rebuild from a clean checkout gives the same image contents.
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

# The Java runtime comes from the hardened Temurin 21 JRE image (a COPY source only). Spark's own launcher scripts need bash and the Python 3.12 of the venv, and the
# hardened runtime images have neither a shell nor a package manager, so this image runs on the -dev variant of the hardened Python image, which has both.
FROM dhi.io/eclipse-temurin:21@sha256:8142e83a54809cefbfa06bc75e3b5e5f374bbb273b105f70a5cf98d754daf35c AS jre

FROM dhi.io/python:3.12-dev@sha256:696f343916948987f54df49ca17540090e455018d0f66a7d7f0d3fbcfeccf6c7
SHELL ["/bin/bash", "-o", "pipefail", "-c"]

ARG SPARK_VERSION=4.1.2
ARG SPARK_SHA512=490510e13e97da9493302bb33a802574bc417fcc107441419d1a0f87f2b372000db6e26f831a2bf92bc4b18bdf2c9023b1b6f2d021afdc7d6c19c8a11c03e685
ARG ICEBERG_VERSION=1.11.0
ARG ICEBERG_RUNTIME_SHA512=f4620bb2d20777146a769a8a939a5bed658e1d5708b6a5155e1f6e831c0bfd29bd1f82618dc59bc0f30399ffcb03add3e66656286692dc6c2be94e4e1f4e7479
ARG ICEBERG_AWS_SHA512=bb50f7dc5f36a001efecf15e4d03eff955466f06557261fbacdd7fe0d88113c82e0b9b2af96cd554cef4a1d4c2348fc950270bc3f51cf6bf1e4526f46ce336a0

# Python 3.12 and the CA bundle come with the base image, so no package is installed. The Java runtime is copied from the JRE stage.
COPY --from=jre /usr/lib/jvm/temurin-21 /usr/lib/jvm/temurin-21

WORKDIR /opt
RUN fetch() { python3 -c 'import sys, urllib.request; urllib.request.urlretrieve(sys.argv[1], sys.argv[2])' "$1" "$2"; } \
    && fetch "https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop3.tgz" spark.tgz \
    && echo "${SPARK_SHA512}  spark.tgz" | sha512sum --check --strict \
    && python3 -c 'import tarfile; tarfile.open("spark.tgz").extractall(".", filter="fully_trusted")' && rm spark.tgz && mv "spark-${SPARK_VERSION}-bin-hadoop3" spark

RUN fetch() { python3 -c 'import sys, urllib.request; urllib.request.urlretrieve(sys.argv[1], sys.argv[2])' "$1" "$2"; } \
    && base="https://repo1.maven.org/maven2/org/apache/iceberg" \
    && fetch "${base}/iceberg-spark-runtime-4.1_2.13/${ICEBERG_VERSION}/iceberg-spark-runtime-4.1_2.13-${ICEBERG_VERSION}.jar" "spark/jars/iceberg-spark-runtime-4.1_2.13-${ICEBERG_VERSION}.jar" \
    && echo "${ICEBERG_RUNTIME_SHA512}  spark/jars/iceberg-spark-runtime-4.1_2.13-${ICEBERG_VERSION}.jar" | sha512sum --check --strict \
    && fetch "${base}/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar" "spark/jars/iceberg-aws-bundle-${ICEBERG_VERSION}.jar" \
    && echo "${ICEBERG_AWS_SHA512}  spark/jars/iceberg-aws-bundle-${ICEBERG_VERSION}.jar" | sha512sum --check --strict

COPY requirements.txt /opt/requirements.txt
RUN python -m venv /opt/venv \
    && /opt/venv/bin/pip install --no-cache-dir --require-hashes --only-binary=:all: -r /opt/requirements.txt

ENV JAVA_HOME=/usr/lib/jvm/temurin-21 \
    SPARK_HOME=/opt/spark \
    PATH=/usr/lib/jvm/temurin-21/bin:/opt/venv/bin:/opt/spark/bin:${PATH} \
    PYSPARK_PYTHON=/opt/venv/bin/python \
    PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.9-src.zip

# Run as an unprivileged user; the project's code and the read-only AWS profile are mounted at run time.
# The hardened base has no useradd: the user is added to the passwd and group files, because Hadoop's login (UserGroupInformation) fails for a user ID it cannot find there.
RUN echo 'spark:x:10001:10001::/opt/spark_home:/usr/sbin/nologin' >> /etc/passwd \
    && echo 'spark:x:10001:' >> /etc/group \
    && install -d -o 10001 -g 10001 /opt/spark_home
ENV HOME=/opt/spark_home
USER 10001
WORKDIR /workspace

# The deadline entrypoint every finite job runs under (D1 section 5 item 1); the label lets the launcher refuse an image without it.
COPY --from=deadline --chmod=0755 /deadline_run /opt/hai/deadline_run
# The helper every task starts the step program through (infra/jobs host.tf task_step_entry): it makes the step the child subreaper of its program.
COPY --from=deadline --chmod=0755 /subreaper_exec /opt/hai/subreaper_exec
# The first program of the layer and bronze tasks: it downloads the staged code archive of the run (infra/jobs host.tf stage_fetch_path), so the task needs no other code before it.
COPY --from=hai --chmod=0555 stage_fetch.py /opt/hai/stage_fetch.py
# The command of the guard container of a layer task (infra/jobs layers.tf): the image holds it, so no task definition carries program text.
COPY --from=hai --chmod=0555 task_guard.py /opt/hai/task_guard.py
LABEL hai.deadline_entrypoint="1" hai.deadline_implementation="go"
