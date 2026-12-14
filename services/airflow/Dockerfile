FROM apache/airflow:3.1.3-python3.10

# --- als root: Systempakete und Dateien ---
USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
 && rm -rf /var/lib/apt/lists/* \
 && ln -s "$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")" /usr/lib/jvm/java-17
ENV JAVA_HOME=/usr/lib/jvm/java-17

RUN mkdir -p /opt/extra-jars
ARG MAVEN=https://repo1.maven.org/maven2
ADD --chmod=644 ${MAVEN}/org/apache/hadoop/hadoop-aws/3.4.1/hadoop-aws-3.4.1.jar /opt/extra-jars/
ADD --chmod=644 ${MAVEN}/software/amazon/awssdk/bundle/2.24.6/bundle-2.24.6.jar  /opt/extra-jars/
ADD --chmod=644 ${MAVEN}/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar /opt/extra-jars/

ENV SPARK_CONF_DIR=/opt/spark-conf
COPY spark/spark-defaults.conf /opt/spark-conf/spark-defaults.conf
COPY airflow/spark-driver.conf /tmp/spark-driver.conf
RUN cat /tmp/spark-driver.conf >> /opt/spark-conf/spark-defaults.conf

# --- als airflow: Python-Pakete ---
USER airflow
RUN pip install --no-cache-dir "apache-airflow==3.1.3" "pyspark==4.0.1"
RUN pip install --no-cache-dir "apache-airflow==3.1.3" "pytest==8.3.5"