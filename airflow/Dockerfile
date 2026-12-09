FROM apache/airflow:2.10.3-python3.11

USER root
RUN apt-get update && \
    apt-get install -y --no-install-recommends openjdk-17-jre-headless procps curl && \
    apt-get clean && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-arm64
RUN if [ ! -d "$JAVA_HOME" ]; then \
        ln -s /usr/lib/jvm/java-17-openjdk-* /usr/lib/jvm/java-17-openjdk-default; \
    fi

USER airflow
RUN pip install --no-cache-dir \
    pyspark==3.5.3 \
    boto3==1.35.99 \
    psycopg2-binary==2.9.10 \
    requests==2.32.3

# Download Spark S3A + PostgreSQL JARs into PySpark jars directory
RUN PYSPARK_JARS=$(python -c "import pyspark, os; print(os.path.join(os.path.dirname(pyspark.__file__), 'jars'))") && \
    curl -fsSL -o ${PYSPARK_JARS}/postgresql-42.7.4.jar \
        https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar && \
    curl -fsSL -o ${PYSPARK_JARS}/hadoop-aws-3.3.4.jar \
        https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar && \
    curl -fsSL -o ${PYSPARK_JARS}/aws-java-sdk-bundle-1.12.262.jar \
        https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar
