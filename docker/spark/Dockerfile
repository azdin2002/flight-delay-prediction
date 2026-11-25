
FROM apache/spark:4.2.1-scala2.13-java17-python3-ubuntu

USER root

# Create Spark configuration and persistent Ivy cache directories
RUN mkdir -p /opt/spark/conf \
    /opt/spark/.home/.ivy2.5.2/cache \
    /opt/spark/.home/.ivy2.5.2/jars \
    && chown -R 185:185 /opt/spark/conf /opt/spark/.home

COPY --chown=spark:spark docker/spark/conf/ /opt/spark/conf/
COPY --chown=spark:spark config/spark/hive-site.xml /opt/spark/conf/hive-site.xml
COPY docker/spark/requirements.txt /tmp/spark-requirements.txt
RUN python3 -m pip install --no-cache-dir \
    -r /tmp/spark-requirements.txt \
    && rm /tmp/spark-requirements.txt

ENV SPARK_CONF_DIR=/opt/spark/conf
ENV HADOOP_CONF_DIR=/opt/spark/conf

# Python
ENV PYSPARK_PYTHON=python3
ENV PYSPARK_DRIVER_PYTHON=python3

# Writable Java home for Ivy and Maven dependency resolution
ENV HOME=/opt/spark/.home
ENV JAVA_TOOL_OPTIONS="-Duser.home=/opt/spark/.home"

USER 185:185

WORKDIR /opt/spark/work-dir
