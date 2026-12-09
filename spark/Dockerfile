FROM apache/spark:3.5.3-python3

USER root

RUN pip install --no-cache-dir \
    psycopg2-binary==2.9.10 \
    boto3==1.35.99 \
    kafka-python-ng==2.2.3 \
    requests==2.32.3

# Pre-bake Spark connectors: Kafka, S3A (MinIO), PostgreSQL JDBC
ARG JARS_DIR=/opt/spark/jars
RUN curl -fsSL -o ${JARS_DIR}/postgresql-42.7.4.jar \
        https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar && \
    curl -fsSL -o ${JARS_DIR}/hadoop-aws-3.3.4.jar \
        https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar && \
    curl -fsSL -o ${JARS_DIR}/aws-java-sdk-bundle-1.12.262.jar \
        https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar && \
    curl -fsSL -o ${JARS_DIR}/spark-sql-kafka-0-10_2.12-3.5.3.jar \
        https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar && \
    curl -fsSL -o ${JARS_DIR}/spark-token-provider-kafka-0-10_2.12-3.5.3.jar \
        https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar && \
    curl -fsSL -o ${JARS_DIR}/kafka-clients-3.4.1.jar \
        https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar && \
    curl -fsSL -o ${JARS_DIR}/commons-pool2-2.11.1.jar \
        https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar

WORKDIR /opt/spark-apps
COPY common/ /opt/spark-apps/common/
COPY jobs/ /opt/spark-apps/jobs/

ENV PYTHONPATH=/opt/spark-apps
USER spark
