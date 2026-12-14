FROM eclipse-temurin:8-jre

# The generator is pinned to a full commit so that raw data is reproducible.
# The same SHA is written next to every freshly generated dataset by
# entrypoint.sh (.ivmbench-generator-revision).
ARG TPCDI_GENERATOR_REPO=https://github.com/shannon-barrow/databricks-tpc-di.git
ARG TPCDI_GENERATOR_COMMIT=fdabb3da316cd7b9cbb35291f92d0b99d07ccee2

RUN printf '%s' "${TPCDI_GENERATOR_COMMIT}" | grep -Eq '^[0-9a-f]{40}$' && \
    apt-get update && apt-get install -y --no-install-recommends git unzip curl && \
    git init -q /tmp/databricks-tpc-di && \
    cd /tmp/databricks-tpc-di && \
    git remote add origin "${TPCDI_GENERATOR_REPO}" && \
    git sparse-checkout set src/tools/datagen && \
    git fetch --depth 1 --filter=blob:none origin "${TPCDI_GENERATOR_COMMIT}" && \
    git checkout -q --detach FETCH_HEAD && \
    test "$(git rev-parse HEAD)" = "${TPCDI_GENERATOR_COMMIT}" && \
    mkdir -p /opt/digen && \
    echo "${TPCDI_GENERATOR_COMMIT}" > /opt/tpcdi-generator-revision && \
    cp /tmp/databricks-tpc-di/src/tools/datagen/DIGen.jar /opt/digen/ && \
    cp -r /tmp/databricks-tpc-di/src/tools/datagen/pdgf /opt/digen/pdgf && \
    cd /opt/digen && \
    unzip -j DIGen.jar commons-cli-1.2.jar && \
    rm -rf /tmp/databricks-tpc-di && \
    apt-get purge -y git unzip && apt-get autoremove -y && rm -rf /var/lib/apt/lists/*

LABEL org.openivm.tpcdi.generator.repo="${TPCDI_GENERATOR_REPO}" \
      org.openivm.tpcdi.generator.commit="${TPCDI_GENERATOR_COMMIT}"

COPY entrypoint.sh /opt/entrypoint.sh
RUN chmod +x /opt/entrypoint.sh

ENTRYPOINT ["/opt/entrypoint.sh"]
