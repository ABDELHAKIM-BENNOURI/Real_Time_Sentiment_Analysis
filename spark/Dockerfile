FROM apache/spark:3.4.1

USER root
WORKDIR /app

# Install python3-pip if not present in the base image (usually is, but let's be safe or just rely on image)
# Apache Spark image is based on Java, but typically includes python.
# Current user in apache/spark is 'spark' (uid 185). Switched to root to install deps.

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Pre-download Spark Kafka connector JAR to avoid Ivy cache issues at runtime
RUN mkdir -p /opt/spark/jars/extra && \
    curl -L -o /opt/spark/jars/extra/spark-sql-kafka-0-10_2.12-3.4.1.jar \
    https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.4.1/spark-sql-kafka-0-10_2.12-3.4.1.jar && \
    curl -L -o /opt/spark/jars/extra/kafka-clients-3.4.1.jar \
    https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar && \
    curl -L -o /opt/spark/jars/extra/spark-token-provider-kafka-0-10_2.12-3.4.1.jar \
    https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.4.1/spark-token-provider-kafka-0-10_2.12-3.4.1.jar && \
    curl -L -o /opt/spark/jars/extra/commons-pool2-2.11.1.jar \
    https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar

COPY . .

# Checkpoint directory
RUN mkdir -p /tmp/checkpoint && \
    chmod -R 777 /tmp/checkpoint && \
    mkdir -p /home/spark/.ivy2/cache && \
    chmod -R 777 /home/spark/.ivy2

# Switch back to spark user for security if needed, or stick with root for simplicity in this lab
USER 185
