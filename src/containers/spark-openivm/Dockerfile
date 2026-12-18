ARG JDK_MAJOR=21
ARG JDK_IMAGE=eclipse-temurin:${JDK_MAJOR}-jdk-jammy@sha256:d8f38a1b0dd10ea48bfdd161614157d29ef6154ca86371446dcd54cadcda8faf
ARG MAVEN_IMAGE=maven:3.9-eclipse-temurin-21@sha256:99e61abcff91a9b1333463bd8451fb18495d6eba9250ac66a338b518f8278320

# Livy master is the first line with Spark 4 / Scala 2.13 support (LIVY-1041); no
# release carries it yet, so build a pinned commit.
FROM ${MAVEN_IMAGE} AS livy-builder
ARG LIVY_REPO=https://github.com/apache/livy.git
ARG LIVY_COMMIT=d59ebeccac1ef19942532b139b5f85d0d25a7518
ARG SPARK_VERSION=4.1.0
RUN apt-get update && apt-get install -y --no-install-recommends git unzip && \
    apt-get clean && rm -rf /var/lib/apt/lists/*
WORKDIR /livy
RUN set -eu; \
    git init -q .; \
    git remote add origin "${LIVY_REPO}"; \
    git fetch -q --depth 1 origin "${LIVY_COMMIT}"; \
    git checkout -q --detach FETCH_HEAD; \
    test "$(git rev-parse HEAD)" = "${LIVY_COMMIT}"
COPY --from=livy-patches /ivm-ds.patch /tmp/ivm-ds.patch
RUN git apply /tmp/ivm-ds.patch
RUN set -eu; \
    mvn -B -ntp -pl assembly -am package \
        -DskipTests -DskipITs -Dmaven.javadoc.skip=true \
        -Dcheckstyle.skip -Dscalastyle.skip \
        -Dspark.version="${SPARK_VERSION}"; \
    unzip -q assembly/target/apache-livy-*-bin.zip -d /dist; \
    mv /dist/apache-livy-* /opt/livy

FROM ${JDK_IMAGE}

ARG JDK_MAJOR
ARG SPARK_VERSION=4.1.0
ARG SCALA_VERSION=2.13.17
ARG DELTA_VERSION=4.2.0
ARG SPARK_SHA512=fff7f929d98779b096a2d2395b1b9db1ce277660f3852dd45e1457c373013f2669074315252181a3cea291d8f3a726c70f7f9b247e723edbf8080f40888edde1
ARG YQ_VERSION=v4.55.1
ARG YQ_SHA256=6e92be74575f4a03255b0aff9f7fcba37071a26c955387d4f62ca21ed4e190e9
ARG LIVY_COMMIT=d59ebeccac1ef19942532b139b5f85d0d25a7518

USER root

# `javac` (metastore schema init), `envsubst` (config templates), `free` (resource
# sizing) and `curl` (readiness probes) are used by entrypoint.sh. The bundled
# openivm `duckdb` CLI (mounted from /opt/spark-openivm, built with GCC 13) is
# executed HERE by the spark driver's OpenIvmCompiler to classify each MV; the
# bind-mounted artifacts include matching libstdc++ and libgcc for that CLI.
RUN apt-get update && apt-get install -y --no-install-recommends \
        ca-certificates curl gettext-base procps libstdc++6 && \
    apt-get clean && rm -rf /var/lib/apt/lists/*

RUN set -eu; \
    curl -fsSL --retry 5 -o /usr/local/bin/yq \
        "https://github.com/mikefarah/yq/releases/download/${YQ_VERSION}/yq_linux_amd64"; \
    echo "${YQ_SHA256}  /usr/local/bin/yq" | sha256sum -c -; \
    chmod +x /usr/local/bin/yq

RUN set -eu; \
    curl -fsSL --retry 5 -o /tmp/spark.tgz \
        "https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop3.tgz"; \
    echo "${SPARK_SHA512}  /tmp/spark.tgz" | sha512sum -c -; \
    tar -xzf /tmp/spark.tgz -C /opt; \
    mv "/opt/spark-${SPARK_VERSION}-bin-hadoop3" /opt/spark; \
    rm /tmp/spark.tgz

# The Spark distribution ships neither Delta nor a SQL Server driver. Delta's
# Jackson, RoaringBitmap and log4j dependencies are deliberately not added:
# Spark already provides newer versions of them.
RUN set -eu; \
    M=https://repo1.maven.org/maven2; \
    cd /opt/spark/jars; \
    fetch() { curl -fsSL --retry 5 -o "$2" "$M/$1/$2" && echo "$3  $2" | sha256sum -c -; }; \
    fetch io/delta/delta-spark_4.1_2.13/${DELTA_VERSION} delta-spark_4.1_2.13-${DELTA_VERSION}.jar 8480050a55c7e50427f3bec3af9243f98fc7cbfa453a2ef55e6ea8d0b7b121ff; \
    fetch io/delta/delta-storage/${DELTA_VERSION} delta-storage-${DELTA_VERSION}.jar 2d84df76551f2b3cd27b120abec67ccbba324cea6ec45eb659edcc54234f99f3; \
    fetch io/delta/delta-kernel-api/${DELTA_VERSION} delta-kernel-api-${DELTA_VERSION}.jar 7c5e742192794b069ac64fb40ab0933e1a70d27f1f32805bdd8c06af1d4df012; \
    fetch io/delta/delta-kernel-defaults/${DELTA_VERSION} delta-kernel-defaults-${DELTA_VERSION}.jar ce6cfcde63a1642fc71b836b90a4056b9b8c90d22fb66e8d103bf33f750419c7; \
    fetch io/delta/delta-kernel-unitycatalog/${DELTA_VERSION} delta-kernel-unitycatalog-${DELTA_VERSION}.jar 8bbdfe74de90dea403e8c749da045a62f96810378f362ab99e7e030f75963b49; \
    fetch io/unitycatalog/unitycatalog-client/0.4.1 unitycatalog-client-0.4.1.jar 133ac960d301f2c95ef3c763f88e04939de76938892e144393e4018d29dd3469; \
    fetch com/microsoft/sqlserver/mssql-jdbc/12.10.2.jre11 mssql-jdbc-12.10.2.jre11.jar dbf27d0d7ff85f133bbc80b0282ec2cd4d1fa1f0954033dd6bbd68612a1c0a6e

COPY --from=livy-builder /opt/livy /opt/livy

# Fail the build if the labelled toolchain versions are not the ones in the image.
RUN set -eu; \
    java -version 2>&1 | head -n1 | grep -q "\"${JDK_MAJOR}\."; \
    test -f "/opt/spark/jars/scala-library-${SCALA_VERSION}.jar"; \
    test -f "/opt/spark/jars/delta-storage-${DELTA_VERSION}.jar"

LABEL org.openivm.spark.version="${SPARK_VERSION}" \
      org.openivm.scala.version="${SCALA_VERSION}" \
      org.openivm.java.version="${JDK_MAJOR}" \
      org.openivm.delta.version="${DELTA_VERSION}" \
      org.openivm.livy.commit="${LIVY_COMMIT}"

COPY config/ /opt/spark-benchmark/config/
COPY entrypoint.sh /opt/spark-benchmark/entrypoint.sh
RUN chmod +x /opt/spark-benchmark/entrypoint.sh

EXPOSE 8998

ENTRYPOINT ["/opt/spark-benchmark/entrypoint.sh"]
