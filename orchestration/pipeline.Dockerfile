# Image run by every Airflow task (DockerOperator).
# Same base as the analytics image (Spark 3.5.1 + numpy/pandas for MLlib), plus the
# code of the 3 Spark modules, so Airflow does not need any bind mount.
# Self-contained: it can be built on a fresh machine without building another image first.
FROM apache/spark:3.5.1-scala2.12-java17-python3-ubuntu

USER root

# PySpark MLlib needs numpy/pandas (same pinned versions as analytics/Dockerfile)
RUN pip3 install --no-cache-dir "numpy==1.26.4" "pandas==2.2.3"

# Download every Spark JAR (Hudi, Kafka, S3A/AWS, PostgreSQL JDBC) ONCE, at build time,
# into /tmp/ivy (the cache used by submit.sh). Tasks then start without any download,
# even on a fresh machine or without internet during the demo.
RUN echo "pass" > /tmp/noop.py \
 && /opt/spark/bin/spark-submit --master "local[1]" \
      --conf "spark.jars.ivy=/tmp/ivy" \
      --packages "org.apache.hudi:hudi-spark3.5-bundle_2.12:0.15.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262,org.postgresql:postgresql:42.7.4" \
      /tmp/noop.py \
 && rm /tmp/noop.py

# Lakehouse (Mohamed): Bronze + Silver
COPY lakehouse/src     /opt/lakehouse/src
COPY lakehouse/tools   /opt/lakehouse/tools
COPY lakehouse/submit.sh lakehouse/run_all.sh /opt/lakehouse/

# Analytics (Kamal): Gold, DORA, MLlib
COPY analytics/src     /opt/analytics/src
COPY analytics/tools   /opt/analytics/tools
COPY analytics/submit.sh analytics/run_all.sh /opt/analytics/

# Orchestration (Youssef): Gold -> PostgreSQL export
COPY orchestration/jobs /opt/orchestration/jobs

# Remove Windows line endings (CRLF) and make the scripts executable
RUN sed -i 's/\r$//' /opt/lakehouse/*.sh /opt/analytics/*.sh \
 && chmod +x /opt/lakehouse/*.sh /opt/analytics/*.sh

ENV PYTHONPATH=/opt/analytics/src:/opt/lakehouse/src

# The base Spark image has its own entrypoint; Airflow gives the full command instead
ENTRYPOINT []
