# Image run by every Airflow task (DockerOperator).
# It starts from Kamal's analytics image (Spark 3.5.1 + numpy/pandas) and copies
# the code of the 3 Spark modules inside, so Airflow does not need any bind mount.
FROM cicd-analytics-spark:local

USER root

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