# docker/spark/Dockerfile
FROM apache/spark:3.4.1

USER root
RUN apt-get update && \
    apt-get install -y --no-install-recommends bash curl && \
    rm -rf /var/lib/apt/lists/*

ENV SPARK_HOME=/opt/spark
ENV PATH=/opt/spark/bin:/usr/bin:/bin:$PATH