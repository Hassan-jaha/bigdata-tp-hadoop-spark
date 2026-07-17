FROM ubuntu:20.04

WORKDIR /root
ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update && apt-get install -y \
    openssh-server openjdk-8-jdk wget python3 python3-pip curl && \
    rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64
ENV HADOOP_HOME=/usr/local/hadoop
ENV SPARK_HOME=/opt/spark
ENV HADOOP_CONF_DIR=/usr/local/hadoop/etc/hadoop
ENV PATH=$PATH:$JAVA_HOME/bin:$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$SPARK_HOME/bin

# ---------- Hadoop ----------
RUN wget -q https://archive.apache.org/dist/hadoop/common/hadoop-3.3.6/hadoop-3.3.6.tar.gz && \
    tar -xzf hadoop-3.3.6.tar.gz && mv hadoop-3.3.6 /usr/local/hadoop && rm hadoop-3.3.6.tar.gz

# ---------- Spark ----------
RUN wget -q https://archive.apache.org/dist/spark/spark-3.5.1/spark-3.5.1-bin-hadoop3.tgz && \
    tar -xzf spark-3.5.1-bin-hadoop3.tgz && mv spark-3.5.1-bin-hadoop3 /opt/spark && rm spark-3.5.1-bin-hadoop3.tgz

# ---------- SSH sans mot de passe (clé bakée dans l'image) ----------
RUN ssh-keygen -t rsa -P '' -f /root/.ssh/id_rsa && \
    cat /root/.ssh/id_rsa.pub >> /root/.ssh/authorized_keys && \
    chmod 700 /root/.ssh && chmod 600 /root/.ssh/authorized_keys /root/.ssh/id_rsa && \
    printf 'Host *\n    StrictHostKeyChecking no\n    UserKnownHostsFile /dev/null\n' > /root/.ssh/config

# ---------- hadoop-env.sh ----------
RUN printf '%s\n' \
  'export JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64' \
  'export HADOOP_HOME=/usr/local/hadoop' \
  'export HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop' \
  'export HDFS_NAMENODE_USER=root' \
  'export HDFS_DATANODE_USER=root' \
  'export HDFS_SECONDARYNAMENODE_USER=root' \
  'export YARN_RESOURCEMANAGER_USER=root' \
  'export YARN_NODEMANAGER_USER=root' \
  > /usr/local/hadoop/etc/hadoop/hadoop-env.sh

# ---------- core-site.xml ----------
RUN printf '%s\n' \
  '<configuration>' \
  '  <property>' \
  '    <name>fs.defaultFS</name>' \
  '    <value>hdfs://hadoop-master:9000</value>' \
  '  </property>' \
  '</configuration>' \
  > /usr/local/hadoop/etc/hadoop/core-site.xml

# ---------- hdfs-site.xml ----------
RUN printf '%s\n' \
  '<configuration>' \
  '  <property>' \
  '    <name>dfs.replication</name>' \
  '    <value>2</value>' \
  '  </property>' \
  '  <property>' \
  '    <name>dfs.namenode.name.dir</name>' \
  '    <value>/usr/local/hadoop/data/nameNode</value>' \
  '  </property>' \
  '  <property>' \
  '    <name>dfs.datanode.data.dir</name>' \
  '    <value>/usr/local/hadoop/data/dataNode</value>' \
  '  </property>' \
  '</configuration>' \
  > /usr/local/hadoop/etc/hadoop/hdfs-site.xml

# ---------- mapred-site.xml ----------
RUN printf '%s\n' \
  '<configuration>' \
  '  <property>' \
  '    <name>mapreduce.framework.name</name>' \
  '    <value>yarn</value>' \
  '  </property>' \
  '  <property>' \
  '    <name>yarn.app.mapreduce.am.env</name>' \
  '    <value>HADOOP_MAPRED_HOME=/usr/local/hadoop</value>' \
  '  </property>' \
  '  <property>' \
  '    <name>mapreduce.map.env</name>' \
  '    <value>HADOOP_MAPRED_HOME=/usr/local/hadoop</value>' \
  '  </property>' \
  '  <property>' \
  '    <name>mapreduce.reduce.env</name>' \
  '    <value>HADOOP_MAPRED_HOME=/usr/local/hadoop</value>' \
  '  </property>' \
  '</configuration>' \
  > /usr/local/hadoop/etc/hadoop/mapred-site.xml

# ---------- yarn-site.xml ----------
RUN printf '%s\n' \
  '<configuration>' \
  '  <property>' \
  '    <name>yarn.resourcemanager.hostname</name>' \
  '    <value>hadoop-master</value>' \
  '  </property>' \
  '  <property>' \
  '    <name>yarn.nodemanager.aux-services</name>' \
  '    <value>mapreduce_shuffle</value>' \
  '  </property>' \
  '</configuration>' \
  > /usr/local/hadoop/etc/hadoop/yarn-site.xml

# ---------- workers ----------
RUN printf 'hadoop-worker1\nhadoop-worker2\n' > /usr/local/hadoop/etc/hadoop/workers

# ---------- Nettoyage universel des fins de ligne (sécurité anti-CRLF) ----------
RUN find /usr/local/hadoop/etc/hadoop -type f -exec sed -i 's/\r$//' {} \;

# Bibliothèques Python utiles pour Spark MLlib / pandas
RUN pip3 install --no-cache-dir numpy pandas

CMD service ssh start && tail -f /dev/null
