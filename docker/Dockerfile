# syntax=docker/dockerfile:1

ARG PG_MAJOR=16

FROM rust:1.99.1-bookworm AS builder

ARG PG_MAJOR
ARG PGRX_VERSION=0.20.1

COPY scripts/ci/keys/ACCC4CF8.asc /tmp/ACCC4CF8.asc

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
      wget ca-certificates gnupg lsb-release \
      build-essential libssl-dev pkg-config clang llvm \
    && gpg --batch --yes --dearmor -o /usr/share/keyrings/postgresql.gpg /tmp/ACCC4CF8.asc \
    && rm -f /tmp/ACCC4CF8.asc \
    && echo "deb [signed-by=/usr/share/keyrings/postgresql.gpg] http://apt.postgresql.org/pub/repos/apt bookworm-pgdg main" \
      > /etc/apt/sources.list.d/pgdg.list \
    && apt-get update \
    && apt-get install -y --no-install-recommends "postgresql-server-dev-${PG_MAJOR}" \
    && rm -rf /var/lib/apt/lists/*

RUN cargo install cargo-pgrx --version "${PGRX_VERSION}" --locked

WORKDIR /build
COPY . .

ENV CARGO_BUILD_JOBS=1 \
    CARGO_PROFILE_RELEASE_PG_LTO=false \
    CARGO_PROFILE_RELEASE_PG_CODEGEN_UNITS=16 \
    RUSTUP_TOOLCHAIN=1.99.1 \
    CARGO_ENCODED_RUSTFLAGS=

RUN cargo pgrx init --pg"${PG_MAJOR}" "/usr/lib/postgresql/${PG_MAJOR}/bin/pg_config" \
    && cargo pgrx package \
      -p pg_koldstore \
      --profile release-pg \
      --no-default-features \
      --features "pg${PG_MAJOR} s3" \
      --pg-config "/usr/lib/postgresql/${PG_MAJOR}/bin/pg_config"

RUN mkdir -p /out/lib /out/extension \
    && SO_FILE="$(find "target/release-pg/koldstore-pg${PG_MAJOR}" -type f -name '*.so' | head -n1)" \
    && test -n "${SO_FILE}" \
    && cp "${SO_FILE}" /out/lib/koldstore.so \
    && cp "target/release-pg/koldstore-pg${PG_MAJOR}/usr/share/postgresql/${PG_MAJOR}/extension/koldstore.control" /out/extension/koldstore.control \
    && cp target/release-pg/koldstore-pg${PG_MAJOR}/usr/share/postgresql/${PG_MAJOR}/extension/koldstore--*.sql /out/extension/

FROM postgres:${PG_MAJOR}-bookworm

ARG PG_MAJOR

COPY --from=builder /out/extension/ /tmp/koldstore-ext/
COPY --from=builder /out/lib/koldstore.so /tmp/koldstore-lib/koldstore.so
COPY docker/init/ /docker-entrypoint-initdb.d/

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && arch="$(dpkg --print-architecture)" \
    && case "${arch}" in \
      amd64) mc_arch="amd64" ;; \
      arm64) mc_arch="arm64" ;; \
      *) echo "unsupported architecture for mc: ${arch}" >&2; exit 1 ;; \
    esac \
    && curl -fsSL "https://dl.min.io/client/mc/release/linux-${mc_arch}/mc" -o /usr/local/bin/mc \
    && chmod +x /usr/local/bin/mc \
    && rm -rf /var/lib/apt/lists/*

RUN EXTDIR="$(pg_config --sharedir)/extension" \
    && LIBDIR="$(pg_config --pkglibdir)" \
    && install -d "${EXTDIR}" "${LIBDIR}" \
    && install -m 0644 /tmp/koldstore-ext/* "${EXTDIR}/" \
    && install -m 0755 /tmp/koldstore-lib/koldstore.so "${LIBDIR}/koldstore.so" \
    && rm -rf /tmp/koldstore-ext /tmp/koldstore-lib \
    && conf_sample="$(pg_config --sharedir)/postgresql.conf.sample" \
    && printf "\n# pg-koldstore local image defaults\n" >> "${conf_sample}" \
    && printf "shared_preload_libraries = 'koldstore'\n" >> "${conf_sample}" \
    && printf "wal_level = logical\n" >> "${conf_sample}"
USER postgres
