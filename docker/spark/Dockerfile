FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu

USER root

# Ensure curl is available for downloading JARs and Spark UI healthchecks
RUN apt-get update && \
    apt-get install -y --no-install-recommends curl ca-certificates && \
    rm -rf /var/lib/apt/lists/*

# Bake all 6 required Spark/Kafka/Iceberg/AWS JARs into /opt/spark/jars/
# NO runtime --packages Maven resolution ever required.
RUN set -eux; \
    MAVEN_BASE="https://repo1.maven.org/maven2"; \
    JARS_DIR="/opt/spark/jars"; \
    curl -fSL "${MAVEN_BASE}/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.6.1/iceberg-spark-runtime-3.5_2.12-1.6.1.jar" \
        -o "${JARS_DIR}/iceberg-spark-runtime-3.5_2.12-1.6.1.jar"; \
    curl -fSL "${MAVEN_BASE}/org/apache/iceberg/iceberg-aws-bundle/1.6.1/iceberg-aws-bundle-1.6.1.jar" \
        -o "${JARS_DIR}/iceberg-aws-bundle-1.6.1.jar"; \
    curl -fSL "${MAVEN_BASE}/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar" \
        -o "${JARS_DIR}/spark-sql-kafka-0-10_2.12-3.5.3.jar"; \
    curl -fSL "${MAVEN_BASE}/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar" \
        -o "${JARS_DIR}/spark-token-provider-kafka-0-10_2.12-3.5.3.jar"; \
    curl -fSL "${MAVEN_BASE}/org/apache/kafka/kafka-clients/3.5.1/kafka-clients-3.5.1.jar" \
        -o "${JARS_DIR}/kafka-clients-3.5.1.jar"; \
    curl -fSL "${MAVEN_BASE}/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar" \
        -o "${JARS_DIR}/commons-pool2-2.11.1.jar"; \
    chmod 644 "${JARS_DIR}"/*.jar

# Prepare writable checkpoint and app directories
RUN mkdir -p /opt/spark/checkpoints /app/streaming && \
    chown -R spark:spark /opt/spark/checkpoints /app

ENV PYTHONPATH=/app \
    PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3 \
    HOME=/opt/spark

WORKDIR /app
USER spark

CMD ["sleep", "infinity"]
