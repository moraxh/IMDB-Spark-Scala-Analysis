FROM apache/spark:3.5.0-scala2.12-java11-python3-ubuntu

USER root

RUN apt-get update && \
    apt-get install -y curl wget git nano && \
    wget https://repo.scala-sbt.org/scalasbt/debian/sbt-1.9.9.deb && \
    apt-get install -y ./sbt-1.9.9.deb && \
    rm sbt-1.9.9.deb && \
    apt-get clean && rm -rf /var/lib/apt/lists/*

ENV SPARK_HOME=/opt/spark
ENV PATH="$PATH:$SPARK_HOME/bin"

WORKDIR /app

CMD ["bash"]
