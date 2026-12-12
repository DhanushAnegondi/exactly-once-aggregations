FROM flink:2.3.1-scala_2.12-java17
USER root
RUN apt-get update -y \
    && apt-get install -y --no-install-recommends python3 python3-pip python3-dev \
    && rm -rf /var/lib/apt/lists/* \
    && ln -s /usr/bin/python3 /usr/bin/python
RUN pip3 install --no-cache-dir --break-system-packages apache-flink==2.3.1
ADD --checksum=sha256:08630bfc4bf1e82cf8d65fbdb04a97967216fc44acd4215708f9a5256fd2928a --chown=flink:flink \
    https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/5.1.0-2.3/flink-sql-connector-kafka-5.1.0-2.3.jar \
    /opt/flink/lib/
RUN mkdir -p /flink/checkpoints /flink/savepoints && chown -R flink:flink /flink
USER flink
