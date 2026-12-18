# Pinned to docker-compose v1 / classic builder semantics — no BuildKit-only
# features (no `--mount=type=cache`, no `# syntax=...` directive) so the
# orchestrator's plain `docker compose build` works without DOCKER_BUILDKIT=1.

# =============================================================================
#  spark-openivm-build — builder for the spark-openivm engine.
#
#  Produces the runtime artifacts that the benchmark's `spark-openivm`
#  service binds at /opt/spark-openivm/:
#    1. openivm-extension.jar      — the Spark SQL extension fat jar
#    2. openivm.duckdb_extension   — DuckDB extension loaded by the spark
#                                    driver's OpenIvmCompiler subprocess
#    3. duckdb                     — DuckDB CLI matching the extension ABI
#    4. libstdc++.so.6, libgcc_s.so.1 — GCC 13 runtime for that CLI
#    5. BUILD-INFO.json            — requested/actual commits, target and
#                                    sha256 of every artifact above
#
#  Stages:
#    1. openivm-builder    — builds the DuckDB CLI and OpenIVM extension.
#                            Keyed only by the native pins, so changing
#                            SPARK_OPENIVM_COMMIT never recompiles it.
#    2. spark-ext-builder  — JDK + sbt; clones openivm-spark @ pinned SHA and
#                            runs `sbt ivmExtension/assembly` for the selected
#                            SPARK_OPENIVM_TARGET.
#    3. final              — Ubuntu 22.04 runtime; aggregates the artifacts at
#                            /opt/spark-openivm/. entrypoint copies them to
#                            ${OUTPUT_DIR:-/output}/.
#
#  Every build arg below defaults to the historical Spark 3.5 / JDK 17 /
#  Scala 2.12 behaviour. Every non-empty commit pin is verified against the
#  checked-out git HEAD and fails the build on mismatch.
# =============================================================================

ARG JDK_VERSION=17

# -----------------------------------------------------------------------------
# Stage 1: openivm-builder
# -----------------------------------------------------------------------------
# Build the openivm duckdb CLI + extension on ubuntu:22.04 (GLIBC 2.35), NOT
# 24.04 (GLIBC 2.39). These artifacts are copied into the ubuntu:22.04 final
# stage and executed there (the spark driver's OpenIvmCompiler shells out to
# the `duckdb` CLI and dlopens `openivm.duckdb_extension`); a 24.04-built binary
# fails on 22.04 with `GLIBC_2.38 not found` / `GLIBCXX_3.4.32 not found`, which
# crashes every per-view compile -> COMPILE_FAILED -> FULL_REFRESH for all views.
# Reuse the GCC 13 toolchain built by the DuckDB OpenIVM builder.
# Keep libstdc++ DYNAMIC (no -static-libstdc++): the CLI and the loadable
# extension must share a single libstdc++.
FROM duckdb-openivm-toolchain:ubuntu22.04-gcc13 AS openivm-builder

ARG UBUNTU_MIRROR=http://archive.ubuntu.com/ubuntu
ARG VCPKG_COMMIT=cd61e1e26a038e82d6550a3ebbe0fbbfe7da78e3
ARG DUCKDB_CLI_SHA256=b676268be4d39e4e41a904442c9796c9914e645cc085c7505f048f2c992b5eca

# vcpkg and the official DuckDB CLI download need these; the unpinned legacy
# recipe does not.
RUN if [ -n "${VCPKG_COMMIT}${DUCKDB_CLI_SHA256}" ]; then \
        if [ "${UBUNTU_MIRROR}" != "http://archive.ubuntu.com/ubuntu" ]; then \
            sed -i "s|http://archive.ubuntu.com/ubuntu|${UBUNTU_MIRROR}|g; s|http://security.ubuntu.com/ubuntu|${UBUNTU_MIRROR}|g" /etc/apt/sources.list; \
        fi && \
        apt-get update -o Acquire::ForceIPv4=true -o Acquire::Retries=3 -o Acquire::http::Timeout=60 && \
        apt-get install -y --no-install-recommends ca-certificates curl pkg-config tar unzip zip && \
        apt-get clean && rm -rf /var/lib/apt/lists/*; \
    fi

WORKDIR /src

ARG OPENIVM_REPO=https://github.com/openivm/openivm.git
ARG OPENIVM_BRANCH=main
ARG OPENIVM_COMMIT=25f0758369c9e7ead1a18e36fad6fa0aa358349f
ARG EXTENSION_CI_TOOLS_COMMIT=c286b12cee2aa16b714e76d0b46e530fcdb6dc05
ARG LPTS_REPO=https://github.com/cwida/lpts.git
ARG LPTS_BRANCH=main
ARG LPTS_COMMIT=1eb1585f71aa52a2f06376287d43cc9879a5d861
ARG LPTS_DUCKLAKE_COMMIT=4c7bb6ad175814f05cfd1af69d90f8418bb04c16
ARG DUCKDB_REF=v2.0.1
ARG DUCKDB_COMMIT=8d78114e90a53823803660bf821f6073ac87da8c
ARG VCPKG_REPO=https://github.com/microsoft/vcpkg.git

# Without LPTS_COMMIT / DUCKDB_COMMIT the OpenIVM revision pins DuckDB and LPTS
# through its submodules. With them, the submodule checkouts are overridden and
# each override is verified.
RUN set -eu; \
    pin() { \
        git -C "$1" fetch --depth 1 origin "$3" || { test -n "$2" && git -C "$1" fetch --depth 50 origin "$2"; }; \
        git -C "$1" checkout -q --detach "$3"; \
        test "$(git -C "$1" rev-parse HEAD)" = "$3"; \
    }; \
    git init -q . ; \
    git remote add origin "${OPENIVM_REPO}"; \
    pin . "${OPENIVM_BRANCH}" "${OPENIVM_COMMIT}"; \
    git config --global url."https://github.com/".insteadOf "git@github.com:"; \
    if [ -n "${LPTS_COMMIT}" ]; then \
        test -n "${LPTS_REPO}"; \
        git config -f .gitmodules submodule.third_party/lpts.url "${LPTS_REPO}"; \
        git submodule sync --recursive; \
        git submodule update --init --recursive --depth 1 duckdb extension-ci-tools; \
    else \
        git submodule update --init --recursive --depth 1 duckdb extension-ci-tools third_party/lpts; \
    fi; \
    if [ -n "${DUCKDB_COMMIT}" ]; then \
        if [ -n "${DUCKDB_REF}" ]; then \
            git -C duckdb fetch --depth 1 origin tag "${DUCKDB_REF}"; \
        else \
            git -C duckdb fetch --depth 1 origin "${DUCKDB_COMMIT}"; \
        fi; \
        git -C duckdb checkout -q --detach "${DUCKDB_COMMIT}"; \
        test "$(git -C duckdb rev-parse HEAD)" = "${DUCKDB_COMMIT}"; \
        git -C duckdb submodule update --init --recursive --depth 1; \
    fi; \
    if [ -n "${EXTENSION_CI_TOOLS_COMMIT}" ]; then \
        test "$(git -C extension-ci-tools rev-parse HEAD)" = "${EXTENSION_CI_TOOLS_COMMIT}"; \
    fi; \
    if [ -n "${LPTS_COMMIT}" ]; then \
        mkdir -p third_party/lpts; \
        git -C third_party/lpts init -q; \
        git -C third_party/lpts remote add origin "${LPTS_REPO}"; \
        pin third_party/lpts "${LPTS_BRANCH}" "${LPTS_COMMIT}"; \
        git -C third_party/lpts submodule update --init --recursive --depth 1; \
    fi; \
    if [ -n "${LPTS_DUCKLAKE_COMMIT}" ]; then \
        test "$(git -C third_party/lpts/third_party/ducklake rev-parse HEAD)" = "${LPTS_DUCKLAKE_COMMIT}"; \
    fi; \
    if [ -n "${VCPKG_COMMIT}" ]; then \
        git clone --filter=blob:none --no-checkout "${VCPKG_REPO}" /opt/vcpkg; \
        pin /opt/vcpkg "" "${VCPKG_COMMIT}"; \
        /opt/vcpkg/bootstrap-vcpkg.sh -disableMetrics; \
    fi; \
    mkdir -p /artifacts; \
    { \
        echo "openivm=$(git rev-parse HEAD)"; \
        echo "extension_ci_tools=$(git -C extension-ci-tools rev-parse HEAD)"; \
        echo "duckdb=$(git -C duckdb rev-parse HEAD)"; \
        echo "lpts=$(git -C third_party/lpts rev-parse HEAD)"; \
        echo "lpts_ducklake=$(git -C third_party/lpts/third_party/ducklake rev-parse HEAD 2>/dev/null || true)"; \
        echo "vcpkg=$(git -C /opt/vcpkg rev-parse HEAD 2>/dev/null || true)"; \
    } > /artifacts/native-commits.env

# Build (release). The benchmark server retains only the end of Docker's output
# on failure, so print the compiler diagnostics again after parallel jobs stop.
# A pinned vcpkg revision selects the same build recipe as openivm-spark CI.
ARG NATIVE_BUILD_JOBS=16
RUN set -eu; \
    jobs="${NATIVE_BUILD_JOBS:-$(nproc)}"; \
    if [ -n "${VCPKG_COMMIT}" ]; then \
        test "$(gcc-13 -dumpversion | cut -d. -f1)" = 13; \
        CC=gcc-13 CXX=g++-13 VCPKG_ROOT=/opt/vcpkg \
        VCPKG_TOOLCHAIN_PATH=/opt/vcpkg/scripts/buildsystems/vcpkg.cmake \
        USE_MERGED_VCPKG_MANIFEST=1 CMAKE_BUILD_PARALLEL_LEVEL="${jobs}" \
        GEN=ninja make release > /tmp/openivm-build.log 2>&1 || { \
            tail -15 /tmp/openivm-build.log; \
            grep -n -B 5 -A 12 -E 'error:|fatal error:|FAILED:' /tmp/openivm-build.log | head -40; \
            exit 1; \
        }; \
    else \
        GEN=ninja make -j"${jobs}" > /tmp/openivm-build.log 2>&1 || { \
            tail -15 /tmp/openivm-build.log; \
            grep -n -B 5 -A 12 -E 'error:|fatal error:|FAILED:' /tmp/openivm-build.log | head -40; \
            exit 1; \
        }; \
    fi

# Collect deliverables. A pinned DUCKDB_CLI_SHA256 replaces the CLI built from
# source with the official release binary, as openivm-spark CI does.
ARG DUCKDB_CLI_VERSION=v2.0.1
RUN set -eu; \
    cp build/release/extension/openivm/openivm.duckdb_extension /artifacts/; \
    if [ -n "${DUCKDB_CLI_SHA256}" ]; then \
        test -n "${DUCKDB_CLI_VERSION}"; \
        mkdir -p /tmp/duckdb-cli; \
        curl -fsSL "https://github.com/duckdb/duckdb/releases/download/${DUCKDB_CLI_VERSION}/duckdb-cli-linux-amd64.tar.gz" \
            -o /tmp/duckdb-cli.tar.gz; \
        printf '%s  %s\n' "${DUCKDB_CLI_SHA256}" /tmp/duckdb-cli.tar.gz | sha256sum -c -; \
        tar -xzf /tmp/duckdb-cli.tar.gz -C /tmp/duckdb-cli; \
        install -m 0755 /tmp/duckdb-cli/duckdb /artifacts/duckdb; \
    else \
        cp build/release/duckdb /artifacts/duckdb; \
    fi; \
    cp -L "$(g++ -print-file-name=libstdc++.so.6)" /artifacts/libstdc++.so.6; \
    cp -L "$(gcc -print-file-name=libgcc_s.so.1)" /artifacts/libgcc_s.so.1; \
    chmod +x /artifacts/duckdb; \
    sha256sum /artifacts/openivm.duckdb_extension /artifacts/duckdb > /artifacts/SHA256SUMS

# -----------------------------------------------------------------------------
# Stage 2: spark-ext-builder — sbt + JDK, builds ivmExtension/assembly.
# -----------------------------------------------------------------------------
FROM eclipse-temurin:${JDK_VERSION}-jdk AS spark-ext-builder

ARG JDK_VERSION
ARG UBUNTU_MIRROR=http://archive.ubuntu.com/ubuntu
ARG SBT_VERSION=1.9.7
ARG SBT_SHA256=23543bc4597b552e8e2c27d695fe672ec235ab8a64f766b37828fb68c6d9d910

ENV DEBIAN_FRONTEND=noninteractive

RUN if [ "${UBUNTU_MIRROR}" != "http://archive.ubuntu.com/ubuntu" ]; then \
        sed -i "s|http://archive.ubuntu.com/ubuntu|${UBUNTU_MIRROR}|g; s|http://security.ubuntu.com/ubuntu|${UBUNTU_MIRROR}|g" \
            /etc/apt/sources.list.d/ubuntu.sources 2>/dev/null || true; \
    fi && \
    apt-get update -o Acquire::ForceIPv4=true -o Acquire::Retries=3 -o Acquire::http::Timeout=60 && \
    apt-get install -y --no-install-recommends \
        ca-certificates curl git && \
    rm -rf /var/lib/apt/lists/*

RUN set -eu; \
    test "$(java -XshowSettings:properties -version 2>&1 | awk -F' = ' '/java.specification.version/ {print $2}')" = "${JDK_VERSION}"; \
    mkdir -p /opt/sbt; \
    curl -fsSL "https://github.com/sbt/sbt/releases/download/v${SBT_VERSION}/sbt-${SBT_VERSION}.tgz" \
        -o /tmp/sbt.tgz; \
    if [ -n "${SBT_SHA256}" ]; then \
        printf '%s  %s\n' "${SBT_SHA256}" /tmp/sbt.tgz | sha256sum -c -; \
    fi; \
    tar -xzf /tmp/sbt.tgz -C /opt; \
    rm /tmp/sbt.tgz; \
    ln -sf /opt/sbt/bin/sbt /usr/local/bin/sbt

# The native artifacts are baked into the assembly jar by the sbt build.
COPY --from=openivm-builder /artifacts/duckdb                 /native/duckdb
COPY --from=openivm-builder /artifacts/openivm.duckdb_extension /native/openivm.duckdb_extension
COPY --from=openivm-builder /artifacts/libstdc++.so.6 /native/libstdc++.so.6
COPY --from=openivm-builder /artifacts/libgcc_s.so.1 /native/libgcc_s.so.1

ARG SPARK_OPENIVM_REPO=https://github.com/openivm/openivm-spark.git
ARG SPARK_OPENIVM_COMMIT=07e5cd13706c2a605cc133a07a1f3a08d654d20f
ARG SPARK_OPENIVM_TARGET=spark-3.5
ARG SCALA_BINARY_VERSION=2.12

WORKDIR /src

RUN set -eu; \
    git init -q . ; \
    git remote add origin "${SPARK_OPENIVM_REPO}"; \
    git fetch --depth 1 origin "${SPARK_OPENIVM_COMMIT}"; \
    git checkout -q --detach FETCH_HEAD; \
    test "$(git rev-parse HEAD)" = "${SPARK_OPENIVM_COMMIT}"; \
    git rev-parse HEAD > /tmp/spark-openivm-commit; \
    if [ -f spark-ext/dev/pins.env ]; then cp spark-ext/dev/pins.env /tmp/openivm-spark-pins.env; \
    else : > /tmp/openivm-spark-pins.env; fi

WORKDIR /src/spark-ext

ENV SBT_OPTS="-Xmx4g -XX:+UseG1GC"
ENV OPENIVM_NATIVE_DIR=/native
ENV OPENIVM_EXTENSION_PATH=/native/openivm.duckdb_extension
ENV OPENIVM_CLI_PATH=/native/duckdb
ENV OPENIVM_CLI_LD_LIBRARY_PATH=/native
ENV OPENIVM_SPARK_TARGET=${SPARK_OPENIVM_TARGET}

# Build the assembly fat jar. BuildKit cache mounts are unavailable in the
# orchestrator's plain `docker compose build` invocation, so we accept a
# slower cold cache here — sbt will re-fetch deps when the builder image changes.
# The jar is looked up under the selected Scala binary version only, so a
# stale artifact of another target is never picked up.
RUN set -eu; \
    sbt -batch \
        'ivmCommon/testOnly org.openivm.spark.common.SparkRefreshRewriterSpec' \
        'ivmCompiler/testOnly org.openivm.spark.compiler.LptsSparkDialectSpec' \
        'ivmCompiler/testOnly org.openivm.spark.compiler.OpenIvmCompilerSpec -- -z "translate the joined TPC-DI offset window initial load"' \
        ivmExtension/assembly; \
    find /src/spark-ext -name 'ivmExtension-*-assembly.jar' -path "*/scala-${SCALA_BINARY_VERSION}/*" > /tmp/assembly-jars.txt; \
    test "$(wc -l < /tmp/assembly-jars.txt)" = 1; \
    cp "$(cat /tmp/assembly-jars.txt)" /tmp/openivm-extension.jar

# Sanity check.
RUN test -s /tmp/openivm-extension.jar && \
    jar tf /tmp/openivm-extension.jar | grep -Fq openivm-native/libstdc++.so.6 && \
    jar tf /tmp/openivm-extension.jar | grep -Fq openivm-native/libgcc_s.so.1

# -----------------------------------------------------------------------------
# Stage 3: final runtime image.
# -----------------------------------------------------------------------------
FROM ubuntu:22.04

ARG JDK_VERSION
ARG SBT_VERSION=1.9.7
ARG SCALA_BINARY_VERSION=2.12
ARG SPARK_OPENIVM_TARGET=spark-3.5
ARG SPARK_OPENIVM_COMMIT=07e5cd13706c2a605cc133a07a1f3a08d654d20f
ARG OPENIVM_COMMIT=25f0758369c9e7ead1a18e36fad6fa0aa358349f
ARG EXTENSION_CI_TOOLS_COMMIT=c286b12cee2aa16b714e76d0b46e530fcdb6dc05
ARG LPTS_COMMIT=1eb1585f71aa52a2f06376287d43cc9879a5d861
ARG LPTS_DUCKLAKE_COMMIT=4c7bb6ad175814f05cfd1af69d90f8418bb04c16
ARG DUCKDB_COMMIT=8d78114e90a53823803660bf821f6073ac87da8c
ARG VCPKG_COMMIT=cd61e1e26a038e82d6550a3ebbe0fbbfe7da78e3
ARG DUCKDB_CLI_VERSION=v2.0.1
ARG DUCKDB_CLI_SHA256=b676268be4d39e4e41a904442c9796c9914e645cc085c7505f048f2c992b5eca
LABEL org.openivm.spark.commit="${SPARK_OPENIVM_COMMIT}" \
      org.openivm.spark.target="${SPARK_OPENIVM_TARGET}" \
      org.openivm.openivm.commit="${OPENIVM_COMMIT}"

# Cache-bust key: hash of the Dockerfile, toolchain image and any optional patches. The orchestrator
# reuses this builder image only when the label still matches.
ARG SPARK_OPENIVM_DOCKERFILE_HASH=""
LABEL org.openivm.spark.dockerfile_hash="${SPARK_OPENIVM_DOCKERFILE_HASH}"

ARG UBUNTU_MIRROR=http://archive.ubuntu.com/ubuntu
RUN if [ "${UBUNTU_MIRROR}" != "http://archive.ubuntu.com/ubuntu" ]; then \
        if [ -f /etc/apt/sources.list ]; then \
            sed -i "s|http://archive.ubuntu.com/ubuntu|${UBUNTU_MIRROR}|g; s|http://security.ubuntu.com/ubuntu|${UBUNTU_MIRROR}|g" /etc/apt/sources.list; \
        fi; \
        if [ -f /etc/apt/sources.list.d/ubuntu.sources ]; then \
            sed -i "s|http://archive.ubuntu.com/ubuntu|${UBUNTU_MIRROR}|g; s|http://security.ubuntu.com/ubuntu|${UBUNTU_MIRROR}|g" /etc/apt/sources.list.d/ubuntu.sources; \
        fi; \
    fi && \
    apt-get update -o Acquire::ForceIPv4=true -o Acquire::Retries=3 -o Acquire::http::Timeout=60 && \
    apt-get install -y --no-install-recommends ca-certificates libstdc++6 && \
    apt-get clean && rm -rf /var/lib/apt/lists/*

COPY --from=openivm-builder /artifacts/libstdc++.so.6 /opt/spark-openivm/libstdc++.so.6
COPY --from=openivm-builder /artifacts/libgcc_s.so.1 /opt/spark-openivm/libgcc_s.so.1
ENV LD_LIBRARY_PATH=/opt/spark-openivm

COPY --from=openivm-builder /artifacts/openivm.duckdb_extension /opt/spark-openivm/openivm.duckdb_extension
COPY --from=openivm-builder /artifacts/duckdb                   /opt/spark-openivm/duckdb
COPY --from=openivm-builder /artifacts/SHA256SUMS               /opt/spark-openivm/SHA256SUMS
COPY --from=openivm-builder /artifacts/native-commits.env       /opt/build-info/native-commits.env
COPY --from=spark-ext-builder /tmp/openivm-extension.jar        /opt/spark-openivm/openivm-extension.jar
COPY --from=spark-ext-builder /tmp/spark-openivm-commit         /opt/build-info/spark-openivm-commit
# pins.env of the built openivm-spark revision; Fabric checks the bundle against it.
COPY --from=spark-ext-builder /tmp/openivm-spark-pins.env       /opt/spark-openivm/openivm-spark-pins.env

# Fail the build if the compiler CLI cannot load the extension with the final
# image's runtime libraries. Otherwise Spark treats every MV as COMPILE_FAILED.
# Revisions that expose openivm_compile_with_facts must also compile a probe
# view for the Spark dialect, and their extension version must match the pin.
RUN set -eu; \
    cli=/opt/spark-openivm/duckdb; \
    ext=/opt/spark-openivm/openivm.duckdb_extension; \
    chmod +x "${cli}"; \
    "${cli}" -unsigned -c "LOAD '${ext}'; SELECT 42;"; \
    cli_version="$("${cli}" --version | awk '{print $1; exit}')"; \
    if [ -n "${DUCKDB_CLI_VERSION}" ]; then test "${cli_version}" = "${DUCKDB_CLI_VERSION}"; fi; \
    ext_version="$("${cli}" -init /dev/null -unsigned -noheader -csv -c \
        "LOAD '${ext}'; SELECT extension_version FROM duckdb_extensions() WHERE extension_name='openivm';")"; \
    if printf '%s' "${ext_version}" | grep -Eq '^[0-9a-f]{7,40}$'; then \
        case "${OPENIVM_COMMIT}" in "${ext_version}"*) ;; *) echo "openivm extension ${ext_version} does not match ${OPENIVM_COMMIT}" >&2; exit 1;; esac; \
    fi; \
    if [ "$("${cli}" -unsigned -noheader -csv -c "LOAD '${ext}'; SELECT count(*) FROM duckdb_functions() WHERE function_name='openivm_compile_with_facts';")" != 0 ]; then \
        mkdir -p /tmp/openivm-runtime; \
        "${cli}" -unsigned -noheader -csv -c "LOAD '${ext}'; \
            SET openivm_files_path='/tmp/openivm-runtime'; CREATE TABLE openivm_runtime_source(id INTEGER); \
            CREATE OR REPLACE MATERIALIZED VIEW openivm_runtime_probe AS SELECT id FROM openivm_runtime_source; \
            SELECT DISTINCT refresh_type_name FROM openivm_compile_with_facts('openivm_runtime_probe', \
            '{\"target_dialect\":\"spark\",\"compile_only\":true}');" | grep -Fx SIMPLE_PROJECTION; \
        rm -rf /tmp/openivm-runtime; \
    fi; \
    echo "${cli_version}" > /opt/build-info/duckdb-cli-version; \
    printf '%s' "${ext_version}" > /opt/build-info/openivm-extension-version

# BUILD-INFO.json records, per pinned source, the requested and the actual
# commit, plus the sha256 of every shipped artifact.
RUN set -eu; \
    . /opt/build-info/native-commits.env; \
    spark_openivm="$(cat /opt/build-info/spark-openivm-commit)"; \
    q() { if [ -n "$1" ]; then printf '"%s"' "$1"; else printf null; fi; }; \
    rec() { printf '    "%s": {"requested": %s, "actual": %s}' "$1" "$(q "$2")" "$(q "$3")"; }; \
    sha() { sha256sum "/opt/spark-openivm/$1" | awk '{print $1}'; }; \
    { \
        printf '{\n  "schema_version": 1,\n'; \
        printf '  "target": "%s",\n  "jdk": "%s",\n  "scala": "%s",\n  "sbt": "%s",\n' \
            "${SPARK_OPENIVM_TARGET}" "${JDK_VERSION}" "${SCALA_BINARY_VERSION}" "${SBT_VERSION}"; \
        printf '  "duckdb_cli": {"requested_version": %s, "actual_version": %s, "requested_sha256": %s},\n' \
            "$(q "${DUCKDB_CLI_VERSION}")" "$(q "$(cat /opt/build-info/duckdb-cli-version)")" "$(q "${DUCKDB_CLI_SHA256}")"; \
        printf '  "openivm_extension_version": %s,\n' "$(q "$(cat /opt/build-info/openivm-extension-version)")"; \
        printf '  "commits": {\n'; \
        rec spark_openivm "${SPARK_OPENIVM_COMMIT}" "${spark_openivm}"; printf ',\n'; \
        rec openivm "${OPENIVM_COMMIT}" "${openivm}"; printf ',\n'; \
        rec lpts "${LPTS_COMMIT}" "${lpts}"; printf ',\n'; \
        rec lpts_ducklake "${LPTS_DUCKLAKE_COMMIT}" "${lpts_ducklake}"; printf ',\n'; \
        rec extension_ci_tools "${EXTENSION_CI_TOOLS_COMMIT}" "${extension_ci_tools}"; printf ',\n'; \
        rec duckdb "${DUCKDB_COMMIT}" "${duckdb}"; printf ',\n'; \
        rec vcpkg "${VCPKG_COMMIT}" "${vcpkg}"; printf '\n  },\n'; \
        printf '  "sha256": {\n'; \
        printf '    "openivm-extension.jar": "%s",\n' "$(sha openivm-extension.jar)"; \
        printf '    "openivm.duckdb_extension": "%s",\n' "$(sha openivm.duckdb_extension)"; \
        printf '    "duckdb": "%s",\n' "$(sha duckdb)"; \
        printf '    "libstdc++.so.6": "%s",\n' "$(sha libstdc++.so.6)"; \
        printf '    "libgcc_s.so.1": "%s"\n  }\n}\n' "$(sha libgcc_s.so.1)"; \
    } > /opt/spark-openivm/BUILD-INFO.json; \
    cat /opt/spark-openivm/BUILD-INFO.json

COPY entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh /opt/spark-openivm/duckdb

ENTRYPOINT ["/entrypoint.sh"]
