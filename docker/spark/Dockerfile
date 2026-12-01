FROM python:3.11-slim-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps curl \
    && rm -rf /var/lib/apt/lists/* \
    && ln -s "$(dirname "$(dirname "$(readlink -f "$(which java)")")")" /opt/java
ENV JAVA_HOME=/opt/java PYTHONUNBUFFERED=1 PYTHONPATH=/opt/atlas
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
WORKDIR /opt/atlas
# umask 000 : les fichiers du lakehouse restent modifiables par le conteneur Airflow
ENTRYPOINT ["/bin/sh", "-c", "umask 0000; exec \"$@\"", "--"]
