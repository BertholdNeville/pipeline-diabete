# Image du cluster : Hadoop 3.3.6, Spark 3.5.3 et Jupyter
FROM ubuntu:22.04

ENV DEBIAN_FRONTEND=noninteractive

# Paquets système
RUN apt-get update \
 && apt-get install -y --no-install-recommends \
        openjdk-11-jdk-headless python3 python3-pip procps nano curl ca-certificates \
 && rm -rf /var/lib/apt/lists/*

# Bibliothèques Python
RUN pip3 install --no-cache-dir \
        jupyterlab==4.2.5 pandas==2.2.3 numpy==1.26.4 matplotlib==3.9.2 pyarrow==17.0.0

# Hadoop
ENV HADOOP_VERSION=3.3.6
ENV HADOOP_HOME=/usr/local/hadoop
ARG HADOOP_URL=https://archive.apache.org/dist/hadoop/common/hadoop-3.3.6/hadoop-3.3.6.tar.gz
COPY Dockerfile hadoop-3.3.6.tar.g[z] /tmp/
RUN cd /tmp \
 && if [ ! -f hadoop-${HADOOP_VERSION}.tar.gz ]; then \
        for essai in 1 2 3 4 5 6 7 8 9 10; do \
            echo ">>> Hadoop, tentative $essai"; \
            curl -fL -C - -o hadoop-${HADOOP_VERSION}.tar.gz "$HADOOP_URL" && break; \
            sleep 5; \
        done; \
    fi \
 && tar -xzf hadoop-${HADOOP_VERSION}.tar.gz -C /usr/local \
 && mv /usr/local/hadoop-${HADOOP_VERSION} ${HADOOP_HOME} \
 && rm -f /tmp/hadoop-${HADOOP_VERSION}.tar.gz /tmp/Dockerfile \
 && rm -rf ${HADOOP_HOME}/share/doc

# Spark
ENV SPARK_VERSION=3.5.3
ENV SPARK_HOME=/usr/local/spark
ARG SPARK_URL=https://archive.apache.org/dist/spark/spark-3.5.3/spark-3.5.3-bin-hadoop3.tgz
COPY Dockerfile spark-3.5.3-bin-hadoop3.tg[z] /tmp/
RUN cd /tmp \
 && if [ ! -f spark-${SPARK_VERSION}-bin-hadoop3.tgz ]; then \
        for essai in 1 2 3 4 5 6 7 8 9 10; do \
            echo ">>> Spark, tentative $essai"; \
            curl -fL -C - -o spark-${SPARK_VERSION}-bin-hadoop3.tgz "$SPARK_URL" && break; \
            sleep 5; \
        done; \
    fi \
 && tar -xzf spark-${SPARK_VERSION}-bin-hadoop3.tgz -C /usr/local \
 && mv /usr/local/spark-${SPARK_VERSION}-bin-hadoop3 ${SPARK_HOME} \
 && rm -f /tmp/spark-${SPARK_VERSION}-bin-hadoop3.tgz /tmp/Dockerfile \
 && ln -s ${SPARK_HOME}/python/lib/py4j-*-src.zip ${SPARK_HOME}/python/lib/py4j.zip

# Variables d'environnement
ENV JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
ENV HADOOP_CONF_DIR=${HADOOP_HOME}/etc/hadoop
ENV YARN_CONF_DIR=${HADOOP_HOME}/etc/hadoop
ENV PYSPARK_PYTHON=python3
ENV PYTHONPATH=${SPARK_HOME}/python:${SPARK_HOME}/python/lib/py4j.zip
ENV PATH=${PATH}:${HADOOP_HOME}/bin:${HADOOP_HOME}/sbin:${SPARK_HOME}/bin
ENV HDFS_NAMENODE_USER=root \
    HDFS_DATANODE_USER=root \
    HDFS_SECONDARYNAMENODE_USER=root \
    YARN_RESOURCEMANAGER_USER=root \
    YARN_NODEMANAGER_USER=root \
    MAPRED_HISTORYSERVER_USER=root

# Réglages de Hadoop : Java, IPv4, mémoire des services
RUN echo "export JAVA_HOME=${JAVA_HOME}" >> ${HADOOP_CONF_DIR}/hadoop-env.sh \
 && echo 'export HADOOP_OPTS="$HADOOP_OPTS -Djava.net.preferIPv4Stack=true"' >> ${HADOOP_CONF_DIR}/hadoop-env.sh \
 && echo 'export HADOOP_HEAPSIZE_MAX=384m' >> ${HADOOP_CONF_DIR}/hadoop-env.sh

# Configuration
COPY config/*.xml ${HADOOP_CONF_DIR}/
COPY config/spark-defaults.conf ${SPARK_HOME}/conf/
COPY entrypoint.sh /entrypoint.sh
RUN sed -i 's/\r$//' /entrypoint.sh ${SPARK_HOME}/conf/spark-defaults.conf \
 && chmod +x /entrypoint.sh

# Dossiers de travail
RUN mkdir -p /hadoop/dfs/name /hadoop/dfs/data /root/notebooks /root/data

WORKDIR /root
ENTRYPOINT ["/entrypoint.sh"]