# syntax=docker/dockerfile:1
FROM apache/spark:4.0.1-python3
USER root
RUN mkdir -p /opt/spark/replays /opt/spark/app && chown spark:spark /opt/spark/replays

ADD --checksum=sha256:a9c5366a61087e7e7ff903c3dc160e80b33d2ea04d365e0795cc4a58befc3a16 --chmod=0644 https://repo.maven.apache.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.13/4.0.1/spark-sql-kafka-0-10_2.13-4.0.1.jar /opt/spark/jars/spark-sql-kafka-0-10_2.13-4.0.1.jar
ADD --checksum=sha256:adaf5b803fdffc4d8d95dad73c11d26f991e590d81ce1b31aa429595aa1c4733 --chmod=0644 https://repo.maven.apache.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.13/4.0.1/spark-token-provider-kafka-0-10_2.13-4.0.1.jar /opt/spark/jars/spark-token-provider-kafka-0-10_2.13-4.0.1.jar
ADD --checksum=sha256:7568b998572d256f0b7bc0afdc1b7a2588b8b08415c62ce314c864a6851ae9d9 --chmod=0644 https://repo.maven.apache.org/maven2/org/apache/kafka/kafka-clients/3.9.1/kafka-clients-3.9.1.jar /opt/spark/jars/kafka-clients-3.9.1.jar
ADD --checksum=sha256:6d3bd18df8410f3e31b031aca582cc109342358a62a2759ebd0c4cdf30d06f8b --chmod=0644 https://repo.maven.apache.org/maven2/org/apache/commons/commons-pool2/2.12.0/commons-pool2-2.12.0.jar /opt/spark/jars/commons-pool2-2.12.0.jar
COPY --chmod=0644 stream_sale.py /opt/spark/app/stream_sale.py
USER 185:185
