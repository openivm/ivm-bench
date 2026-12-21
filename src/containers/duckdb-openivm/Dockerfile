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
ARG OPENIVM_COMMIT=85a7a3e6d5f4694aaf69091f67267e7478c59fe4
RUN git clone "${OPENIVM_REPO}" . && \
    git checkout "${OPENIVM_COMMIT}" && \
    git submodule update --init --recursive

# Statically link libstdc++/libgcc so the binary carries GCC 13's GLIBCXX_3.4.32
# rather than requiring it at runtime (debian bookworm ships GLIBCXX_3.4.30).
# CMake seeds CMAKE_*_LINKER_FLAGS from LDFLAGS at first configure.
ENV CC=gcc-13 \
    CXX=g++-13 \
    LDFLAGS="-static-libstdc++ -static-libgcc"
COPY icu_extension_config.cmake /tmp/icu_extension_config.cmake
# Build the revision-matched ICU/JSON artifacts copied below. OpenIVM's pinned
# config owns static registration, including its benchmark helper executables.
RUN GEN=ninja EXTRA_EXTENSION_CONFIGS=/tmp/icu_extension_config.cmake make -j$(nproc)

# The revisions actually checked out and compiled, for BUILD-INFO.json below:
# per core dependency, the gitlink OpenIVM records and the HEAD of its own
# checkout ("-" when it is not a checked-out repository).
RUN set -eu; \
    mkdir -p /opt/build-info; \
    git rev-parse HEAD > /opt/build-info/openivm-commit; \
    for dep in duckdb extension-ci-tools third_party/lpts; do \
        expected="$(git ls-tree HEAD "${dep}" | awk '$2 == "commit" {print $3}')"; \
        actual=""; \
        if [ -e "${dep}/.git" ]; then actual="$(git -C "${dep}" rev-parse --verify -q HEAD || true)"; fi; \
        printf '%s %s %s\n' "${dep}" "${expected:--}" "${actual:--}"; \
    done > /opt/build-info/dependencies

FROM debian:bookworm-slim

ARG OPENIVM_COMMIT=85a7a3e6d5f4694aaf69091f67267e7478c59fe4
LABEL org.openivm.commit="${OPENIVM_COMMIT}"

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
COPY --from=builder /src/build/release/extension/json/json.duckdb_extension /opt/duckdb-openivm/json.duckdb_extension

# The compiler-bench query corpus travels with the binary so the queries are
# always the ones OPENIVM_COMMIT ships — no submodule in this repo to drift out
# of sync with the pin, and no recursive clone of openivm's own submodules
# (duckdb + lpts + benchbase) just to read ~2.5k small .sql files.
COPY --from=builder /src/benchmark/queries /opt/duckdb-openivm/queries

# BUILD-INFO.json records the requested and the actual OpenIVM commit, the
# expected and checked-out commit of each core dependency, and the sha256 of
# every file the DuckDB arms load. Both duckdb engines run this CLI.
COPY --from=builder /opt/build-info /opt/build-info
RUN set -eu; \
    sha() { sha256sum "/opt/duckdb-openivm/$1" | awk '{print $1}'; }; \
    q() { if [ "$1" != "-" ]; then printf '"%s"' "$1"; else printf null; fi; }; \
    { \
        printf '{\n  "schema_version": 1,\n  "target": "duckdb-cli",\n'; \
        printf '  "commits": {\n    "openivm": {"requested": "%s", "actual": "%s"}\n  },\n' \
            "${OPENIVM_COMMIT}" "$(cat /opt/build-info/openivm-commit)"; \
        printf '  "dependencies": {'; sep=''; \
        while read -r dep expected actual; do \
            printf '%s\n    "%s": {"expected": %s, "actual": %s}' "${sep}" "${dep}" "$(q "${expected}")" "$(q "${actual}")"; \
            sep=','; \
        done < /opt/build-info/dependencies; \
        printf '\n  },\n  "sha256": {\n'; \
        printf '    "duckdb": "%s",\n' "$(sha duckdb)"; \
        printf '    "icu.duckdb_extension": "%s",\n' "$(sha icu.duckdb_extension)"; \
        printf '    "json.duckdb_extension": "%s"\n  }\n}\n' "$(sha json.duckdb_extension)"; \
    } > /opt/duckdb-openivm/BUILD-INFO.json; \
    cat /opt/duckdb-openivm/BUILD-INFO.json

COPY entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh /opt/duckdb-openivm/duckdb /opt/duckdb-openivm/cost_model_benchmark

ENTRYPOINT ["/entrypoint.sh"]
