FROM ubuntu:20.04

WORKDIR /root

RUN apt-get update && apt-get install -y \
    openssh-server openjdk-8-jdk wget

ENV JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64
ENV HADOOP_HOME=/usr/local/hadoop

RUN wget https://archive.apache.org/dist/hadoop/common/hadoop-3.3.6/hadoop-3.3.6.tar.gz
RUN tar -xzf hadoop-3.3.6.tar.gz
RUN mv hadoop-3.3.6 /usr/local/hadoop

COPY config/* /usr/local/hadoop/etc/hadoop/

CMD service ssh start && tail -f /dev/null
