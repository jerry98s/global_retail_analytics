# Local Spark image used by infra/docker/compose/docker-compose.yml
# (profile `spark`). Pinned to Spark 3.4.1 to match EMR 6.15.0 so the
# locally tested identity job matches the EMR step.
#
# Iceberg Spark runtime 1.4.3 matches Flink (infra/docker/flink/versions.env).
#
# JARs are baked in (no `--packages` at submit time) so `-Task spark` does not
# need a host Spark/JDK install or Maven on the laptop.

FROM apache/spark:3.4.1-python3

USER root

ENV ICEBERG_VERSION=1.4.3 \
    PYSPARK_PYTHON=python3

RUN set -eux; \
    apt-get update; \
    apt-get install -y --no-install-recommends curl python3 python3-pip ca-certificates; \
    rm -rf /var/lib/apt/lists/*; \
    ln -sf /usr/bin/python3 /usr/bin/python; \
    cd /opt/spark/jars; \
    curl -fSL --retry 5 -o "iceberg-spark-runtime-3.4_2.12-${ICEBERG_VERSION}.jar" \
        "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.4_2.12/${ICEBERG_VERSION}/iceberg-spark-runtime-3.4_2.12-${ICEBERG_VERSION}.jar"

WORKDIR /opt/spark-identity/identity_resolution
