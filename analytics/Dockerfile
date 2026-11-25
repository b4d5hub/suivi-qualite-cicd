FROM apache/spark:3.5.1-scala2.12-java17-python3-ubuntu

# PySpark MLlib requires numpy, which is not shipped in the upstream Spark image.
USER root
RUN pip3 install --no-cache-dir "numpy==1.26.4" "pandas==2.2.3"
