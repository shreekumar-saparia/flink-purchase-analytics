FROM flink:1.18-scala_2.12

USER root

RUN apt-get update && \
    apt-get install -y \
        python3 \
        python3-pip \
        openjdk-17-jdk \
        build-essential \
    && rm -rf /var/lib/apt/lists/*

RUN ln -sf /usr/bin/python3 /usr/bin/python

# Resolve actual JDK path
RUN JAVA_PATH=$(dirname $(dirname $(readlink -f $(which javac)))) && \
    echo "Detected JAVA_PATH=$JAVA_PATH" && \
    rm -rf /opt/java/openjdk && \
    ln -s $JAVA_PATH /opt/java/openjdk && \
    ls -la /opt/java/openjdk && \
    ls -la /opt/java/openjdk/include

ENV JAVA_HOME=/opt/java/openjdk

RUN pip3 install --no-cache-dir --upgrade \
    pip setuptools wheel

RUN pip3 install --no-cache-dir \
    apache-flink==1.18.0

RUN mkdir -p /tmp/flink-checkpoints && \
    chown -R flink:flink /tmp/flink-checkpoints

USER flink