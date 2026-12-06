# docker build -t clickhouse/stateless-test .
ARG CCTOOLS_TAG
ARG FROM_TAG=latest
ARG REDPANDA_VERSION=v25.1.3
FROM clickhouse/cctools:${CCTOOLS_TAG} AS cctools
FROM redpandadata/redpanda:${REDPANDA_VERSION} AS redpanda

FROM clickhouse/test-base:$FROM_TAG

ARG odbc_driver_url="https://github.com/ClickHouse/clickhouse-odbc/releases/download/v1.1.6.20200320/clickhouse-odbc-1.1.6-Linux.tar.gz"

RUN mkdir /etc/clickhouse-server /etc/clickhouse-keeper /etc/clickhouse-client /usr/share/clickhouse/ && chmod 777 /etc/clickhouse-* /usr/share/clickhouse \
    && mkdir -p /var/lib/clickhouse /var/log/clickhouse-server && chmod 777 /var/log/clickhouse-server /var/lib/clickhouse

RUN addgroup --gid 1000 clickhouse && adduser --uid 1000 --gid 1000 --disabled-password clickhouse
RUN addgroup --gid 1001 clickhouse2 && adduser --uid 1001 --gid 1001 --disabled-password clickhouse2

# moreutils - provides ts fo FT
# expect, bzip2 - requried by FT
# bsdmainutils - provides hexdump for FT
# git - required in one of FT TC
# gnuplot - for perf tests
# imagemagick - for perf tests
# parallel - for perf tests

# golang version 1.13 on Ubuntu 20 is enough for tests
# Install additional packages not included in test-base
RUN apt-get update -y \
    && apt-get install --yes --no-install-recommends \
        brotli \
        lz4 \
        expect \
        bzip2 \
        golang \
        lsof \
        mysql-client=8.0* \
        ncdu \
        netcat-openbsd \
        openssh-client \
        odbcinst \
        openssl \
        postgresql-client \
        qemu-user-static \
        sqlite3 \
        tree \
        unixodbc \
        rustc \
        cargo \
        file \
        jq \
        zip \
        unzip \
        p7zip-full \
        xz-utils \
        gnuplot \
        imagemagick \
        parallel \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/* /var/cache/debconf /tmp/*

ARG AWSCLI_VERSION=2.36.41
ARG AWSCLI_SHA256_X86_64=659c1fe734a9534736fa452bb1b557dd4cccadea5823f45a74c0f09408a93d22
ARG AWSCLI_SHA256_AARCH64=1612cda15d605985d8cb675ec429c8916e3b696fa52325994955dc3215c590a9
RUN arch="$(uname -m)" \
    && case "$arch" in \
        x86_64) sha256="$AWSCLI_SHA256_X86_64" ;; \
        aarch64) sha256="$AWSCLI_SHA256_AARCH64" ;; \
        *) echo "Unsupported architecture: $arch" >&2; exit 1 ;; \
    esac \
    && curl -fsSL "https://awscli.amazonaws.com/awscli-exe-linux-${arch}-${AWSCLI_VERSION}.zip" -o awscliv2.zip \
    && echo "$sha256  awscliv2.zip" | sha256sum --check --strict \
    && unzip -q awscliv2.zip \
    && ./aws/install \
    && rm -rf awscliv2.zip aws

ARG PROTOC_VERSION=25.1
# GitHub's release CDN sometimes returns a short error page with a 2xx status, which curl --fail
# does not catch, so the GitHub downloads below are retried until the archive unpacks.
RUN for attempt in 1 2 3 4 5; do \
        curl -fsSL --connect-timeout 60 --max-time 600 -o /tmp/protoc.zip \
            "https://github.com/protocolbuffers/protobuf/releases/download/v${PROTOC_VERSION}/protoc-${PROTOC_VERSION}-linux-x86_64.zip" \
        && unzip -q -o /tmp/protoc.zip -d /usr/local && break; \
        [ "$attempt" -lt 5 ] || exit 1; \
        sleep 15; \
    done \
    && rm /tmp/protoc.zip

COPY requirements.txt /
RUN python3.13 -m pip install --no-cache-dir -r /requirements.txt

RUN mkdir -p /tmp/clickhouse-odbc-tmp \
  && cd /tmp/clickhouse-odbc-tmp \
  && for attempt in 1 2 3 4 5; do \
        curl -fsSL --connect-timeout 60 --max-time 600 ${odbc_driver_url} -o driver.tar.gz \
        && tar --strip-components=1 -xzf driver.tar.gz clickhouse-odbc-1.1.6-Linux && break; \
        [ "$attempt" -lt 5 ] || exit 1; \
        sleep 15; \
    done \
  && mkdir /usr/local/lib64 -p \
  && cp /tmp/clickhouse-odbc-tmp/lib64/*.so /usr/local/lib64/ \
  && odbcinst -i -d -f /tmp/clickhouse-odbc-tmp/share/doc/clickhouse-odbc/config/odbcinst.ini.sample \
  && odbcinst -i -s -l -f /tmp/clickhouse-odbc-tmp/share/doc/clickhouse-odbc/config/odbc.ini.sample \
  && sed -i 's"=libclickhouseodbc"=/usr/local/lib64/libclickhouseodbc"' /etc/odbcinst.ini \
  && rm -rf /tmp/clickhouse-odbc-tmp

ENV NUM_TRIES=1

# Keep SEAWEEDFS_VERSION in sync with the default in setup_seaweedfs.sh
# to have the same binaries for local running scenario
ARG SEAWEEDFS_VERSION=4.48
ARG TARGETARCH

# Download SeaweedFS (the S3 server for stateless tests); the weed binary is a
# static Go executable. Provisioning (identities, bucket, data upload) is done
# with the weed binary itself plus curl, so no S3 client is needed.
# Fetch with --fail (never write an error body as a "binary") and retry with
# backoff on transient errors/timeouts; otherwise one blip fails the build and
# the image is never pushed, breaking every downstream stateless job with
# "image not found".
RUN arch=${TARGETARCH:-amd64} \
    && for attempt in 1 2 3 4 5; do \
        curl -fL --connect-timeout 60 --max-time 600 \
            "https://github.com/seaweedfs/seaweedfs/releases/download/${SEAWEEDFS_VERSION}/linux_${arch}.tar.gz" -o /tmp/seaweedfs.tar.gz \
        && tar -xzf /tmp/seaweedfs.tar.gz -C / weed && break; \
        [ "$attempt" -lt 5 ] || exit 1; \
        sleep 15; \
    done \
    && rm /tmp/seaweedfs.tar.gz \
    && chmod +x /weed

# Pre-bundle the AIStor (licensed MinIO) binaries so AIStor jobs do not each
# re-fetch them from dl.min.io at runtime: ~22 stateless AIStor jobs start at
# once, and that per-job download was a thundering herd on the external endpoint
# that throttled/stalled the fetch. AIStor jobs copy these into place instead of
# downloading (community jobs use the /weed above).
#
# Pin explicit versions and fetch the versioned RELEASE archives rather than the
# moving `edge` channel: an unpinned URL makes clickhouse/stateless-test
# non-reproducible - rebuilding the same source could silently change the AIStor
# version under CI with no Dockerfile diff.
#
# Use -f so a failed fetch fails the build rather than shipping a truncated binary,
# and retry with backoff so a transient dl.min.io throttle during the concurrent
# multi-arch build does not fail the build and leave the image unpushed.
ARG AISTOR_SERVER_VERSION=2026-03-20T23-11-32Z
ARG AISTOR_CLIENT_VERSION=2026-03-12T04-18-55Z
RUN arch=${TARGETARCH:-amd64} \
    && mkdir -p /opt/aistor \
    && curl -fL --retry 5 --retry-all-errors --retry-delay 5 --connect-timeout 60 --max-time 600 \
        "https://dl.min.io/aistor/minio/release/linux-${arch}/archive/minio.RELEASE.${AISTOR_SERVER_VERSION}" -o /opt/aistor/minio \
    && curl -fL --retry 5 --retry-all-errors --retry-delay 5 --connect-timeout 60 --max-time 600 \
        "https://dl.min.io/aistor/mc/release/linux-${arch}/archive/mc.RELEASE.${AISTOR_CLIENT_VERSION}" -o /opt/aistor/mc \
    && chmod +x /opt/aistor/minio /opt/aistor/mc

# root credentials for the AIStor bundle above
ENV MINIO_ROOT_USER="clickhouse"
ENV MINIO_ROOT_PASSWORD="clickhouse"

# a writable HOME for the object storage clients' state to work without root
RUN chmod 777 /home
ENV HOME="/home"

# Download azurite-rs (Azure Blob Storage emulator in Rust)
# https://github.com/ClickHouse/azurite-rs
ARG AZURITE_RS_VERSION=v0.1.0-1bc0ba9
RUN arch=${TARGETARCH:-amd64} \
    && for attempt in 1 2 3 4 5; do \
        curl -fsSL --connect-timeout 60 --max-time 600 \
            "https://github.com/ClickHouse/azurite-rs/releases/download/${AZURITE_RS_VERSION}/azurite-rs-linux-${arch}.tar.gz" -o /tmp/azurite-rs.tar.gz \
        && tar -xzf /tmp/azurite-rs.tar.gz -C /usr/local/bin/ && break; \
        [ "$attempt" -lt 5 ] || exit 1; \
        sleep 15; \
    done \
    && rm /tmp/azurite-rs.tar.gz \
    && mv /usr/local/bin/azurite-rs-linux-${arch} /usr/local/bin/azurite-rs \
    && chmod +x /usr/local/bin/azurite-rs

# Install Redpanda (Kafka-compatible broker, no JVM required)
COPY --from=redpanda /opt/redpanda /opt/redpanda
ENV PATH="/opt/redpanda/bin:${PATH}"

ENV PYTHONPATH=".:./ci"

#USER clickhouse

# A directory for cache
RUN mkdir /dev/shm/clickhouse

COPY --from=cctools /opt/gdb /opt/gdb
ENV PATH="/opt/gdb/bin:${PATH}"

COPY --from=cctools \
  /opt/openssl-fips/openssl.cnf \
  /opt/openssl-fips/fipsmodule.cnf \
  /opt/openssl-fips/fips.so \
  \
  /etc/ssl/

# Make timezone and locale files writable to randomize them in tests
RUN chmod 666 /etc/timezone /etc/localtime
