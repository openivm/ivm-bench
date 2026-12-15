ARG SBT_IMAGE=sbtscala/scala-sbt:eclipse-temurin-21.0.8_9_1.12.6_2.13.18
FROM ${SBT_IMAGE} AS builder
ARG SPARK_VERSION=4.1.0
ARG SCALA_VERSION=2.13.17
ARG DELTA_VERSION=4.2.0
ARG HADOOP_VERSION=3.4.2

# sbt-assembly of the Spark 4 classpath exhausts the launcher's default 1 GB heap
ENV SBT_OPTS="-Xmx4g -Xss4m"
WORKDIR /app
COPY build.sbt .
COPY project/ project/
RUN sbt -Dspark.version=$SPARK_VERSION \
        -Dscala.version=$SCALA_VERSION \
        -Ddelta.version=$DELTA_VERSION \
        -Dhadoop.version=$HADOOP_VERSION \
        update

COPY src/ src/
RUN sbt -Dspark.version=$SPARK_VERSION \
        -Dscala.version=$SCALA_VERSION \
        -Ddelta.version=$DELTA_VERSION \
        -Dhadoop.version=$HADOOP_VERSION \
        assembly

FROM eclipse-temurin:21-jre

COPY --from=builder /app/target/scala-*/batch-loader-assembly.jar /opt/batch-loader.jar
COPY log4j2.properties /opt/log4j2.properties
COPY entrypoint.sh /opt/entrypoint.sh
RUN chmod +x /opt/entrypoint.sh

ENTRYPOINT ["/opt/entrypoint.sh"]
