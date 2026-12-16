# Build on ubuntu:22.04 (GLIBC 2.35) — NOT 24.04 (GLIBC 2.39). The compiled
# `duckdb` binary is executed by the dbt-server container (python:3.11-slim =
# debian bookworm, GLIBC 2.36), so it must link against GLIBC <= 2.36 or it
# fails at load with `GLIBC_2.38 not found`. 22.04's 2.35 is compatible.
# LPTS needs GCC 13 (GCC 11 fails to compile it), so pull gcc-13 from
# the toolchain PPA and make it the default cc/c++.
FROM ubuntu:22.04 AS toolchain

# Apply download retries to installs as well as index updates.
RUN printf 'Acquire::Retries "5";\nAcquire::ForceIPv4 "true";\nAcquire::http::Timeout "30";\nAcquire::https::Timeout "30";\n' > /etc/apt/apt.conf.d/80-download-retries
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        build-essential cmake ninja-build git ca-certificates python3 \
        libssl-dev software-properties-common gpg-agent && \
    add-apt-repository -y ppa:ubuntu-toolchain-r/test && \
    apt-get update && \
    apt-get install -y --no-install-recommends gcc-13 g++-13 && \
    update-alternatives --install /usr/bin/gcc gcc /usr/bin/gcc-13 100 && \
    update-alternatives --install /usr/bin/g++ g++ /usr/bin/g++-13 100 && \
    apt-get clean && rm -rf /var/lib/apt/lists/*

FROM toolchain AS builder

WORKDIR /src
ARG OPENIVM_REPO=https://github.com/openivm/openivm.git
ARG OPENIVM_COMMIT=d84b5146b6bf7ffd386f6e4eb9452b460e4ab06f
RUN git clone "${OPENIVM_REPO}" . && \
    git checkout "${OPENIVM_COMMIT}" && \
    git submodule update --init --recursive
# Bench-only: build OpenIVM against another LPTS commit than the one OPENIVM_COMMIT pins.
# The commit may sit on a pull-request branch only, so it is fetched by SHA.
ARG LPTS_COMMIT=c4f42bf9872822f97597082351f9c04c33fda8d7
RUN if [ -n "${LPTS_COMMIT}" ]; then \
      cd third_party/lpts && \
      git fetch origin "${LPTS_COMMIT}" && \
      git checkout -q FETCH_HEAD && \
      test "$(git rev-parse HEAD)" = "${LPTS_COMMIT}" && \
      grep -q "BETWEEN (" src/lpts_expression_renderer.cpp; \
    fi

# Statically link libstdc++/libgcc so the binary carries GCC 13's GLIBCXX_3.4.32
# rather than requiring it at runtime (debian bookworm ships GLIBCXX_3.4.30).
# CMake seeds CMAKE_*_LINKER_FLAGS from LDFLAGS at first configure.
ENV CC=gcc-13 \
    CXX=g++-13 \
    LDFLAGS="-static-libstdc++ -static-libgcc"
COPY icu_extension_config.cmake /tmp/icu_extension_config.cmake
# Build ICU as a loadable-only extension. Linking it statically through
# CORE_EXTENSIONS changes generated loader symbols for every OpenIVM benchmark
# helper, whose link lines intentionally contain only OpenIVM's normal static
# dependencies.
RUN GEN=ninja EXTRA_EXTENSION_CONFIGS=/tmp/icu_extension_config.cmake make -j$(nproc)

FROM debian:bookworm-slim

ARG OPENIVM_COMMIT=d84b5146b6bf7ffd386f6e4eb9452b460e4ab06f
LABEL org.openivm.commit="${OPENIVM_COMMIT}"
ARG LPTS_COMMIT=c4f42bf9872822f97597082351f9c04c33fda8d7
LABEL org.openivm.lpts_commit="${LPTS_COMMIT}"

ARG DUCKDB_OPENIVM_DOCKERFILE_HASH=""
LABEL org.openivm.duckdb.dockerfile_hash="${DUCKDB_OPENIVM_DOCKERFILE_HASH}"

COPY --from=toolchain /etc/apt/apt.conf.d/80-download-retries /etc/apt/apt.conf.d/80-download-retries
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        ca-certificates && \
    apt-get clean && rm -rf /var/lib/apt/lists/*

COPY --from=builder /src/build/release/duckdb /opt/duckdb-openivm/duckdb
# Internal: the cost model sweep runs this binary directly rather than through dbt.
COPY --from=builder /src/build/release/extension/openivm/cost_model_benchmark \
     /opt/duckdb-openivm/cost_model_benchmark
COPY --from=builder /src/build/release/extension/icu/icu.duckdb_extension /opt/duckdb-openivm/icu.duckdb_extension

# The compiler-bench query corpus travels with the binary so the queries are
# always the ones OPENIVM_COMMIT ships — no submodule in this repo to drift out
# of sync with the pin, and no recursive clone of openivm's own submodules
# (duckdb + lpts + benchbase) just to read ~2.5k small .sql files.
COPY --from=builder /src/benchmark/queries /opt/duckdb-openivm/queries

COPY entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh /opt/duckdb-openivm/duckdb /opt/duckdb-openivm/cost_model_benchmark

ENTRYPOINT ["/entrypoint.sh"]
