# docker build -t clickhouse/cctools .

# This is a hack to significantly reduce the build time of the clickhouse/binary-builder
# It's based on the assumption that we don't care of the cctools version so much
# It is built from the plain ubuntu image and does not depend on any other image,
# because the other images (e.g. clickhouse/fasttest) copy files from it
FROM ubuntu:24.04 AS base

# See the comment in the clickhouse/fasttest Dockerfile
ARG apt_archive="http://archive.ubuntu.com"
ARG apt_ports_archive="http://ports.ubuntu.com"
RUN find /etc/apt -type f \( -name '*.list' -o -name '*.sources' \) -print0 | xargs -0 -r sed -i \
        -e "s|http://archive.ubuntu.com|$apt_archive|g" \
        -e "s|https://archive.ubuntu.com|$apt_archive|g" \
        -e "s|http://ports.ubuntu.com|$apt_ports_archive|g" \
        -e "s|https://ports.ubuntu.com|$apt_ports_archive|g" \
    && printf 'Acquire::ForceIPv4 "true";\nAcquire::Retries "5";\n' > /etc/apt/apt.conf.d/99-clickhouse-ci

ENV DEBIAN_FRONTEND=noninteractive

FROM base AS builder

RUN apt-get update \
    && apt-get install --yes --no-install-recommends \
        build-essential \
        ca-certificates \
        clang \
        cmake \
        git \
        libgmp-dev \
        libmpfr-dev \
        libzstd-dev \
        make \
        ninja-build \
        perl \
        pkg-config \
        python3 \
        wget

ENV CC=clang
ENV CXX=clang++

RUN git clone https://github.com/tpoechtrager/apple-libtapi.git \
    && cd apple-libtapi \
    && git checkout 15dfc2a8c9a2a89d06ff227560a69f5265b692f9 \
    && INSTALLPREFIX=/cctools NINJA=1 ./build.sh \
    && ./install.sh \
    && cd .. \
    && rm -rf apple-libtapi

# Build and install tools for cross-linking to Darwin (x86-64)
# Build and install tools for cross-linking to Darwin (aarch64)
RUN git clone https://github.com/tpoechtrager/cctools-port.git --branch 986-ld64-711 \
    && cd cctools-port/cctools \
    && ./configure --prefix=/cctools --with-libtapi=/cctools \
        --target=x86_64-apple-darwin \
    && make install -j$(nproc) \
    && make clean \
    && ./configure --prefix=/cctools --with-libtapi=/cctools \
        --target=aarch64-apple-darwin \
    && make install -j$(nproc) \
    && cd ../.. \
    && rm -rf cctools-port

#
# GDB
#
ARG GDB_VERSION=18.1
RUN wget --waitretry 5 --retry-connrefused --retry-on-host-error --retry-on-http-error 403 --tries 10 https://mirrors.kernel.org/sourceware/gdb/releases/gdb-$GDB_VERSION.tar.gz \
    && tar -xvf gdb-$GDB_VERSION.tar.gz \
    && cd gdb-$GDB_VERSION \
    && ./configure --prefix=/opt/gdb --with-separate-debug-dir=/usr/lib/debug --with-zstd \
    && make -j $(nproc) \
    && make install \
    && rm -fr gdb-$GDB_VERSION gdb-$GDB_VERSION.tar.gz

# just in case
RUN /opt/gdb/bin/gdb --version

#
# OpenSSL FIPS
#
# Three things are required to set OpenSSL in FIPS-permissive mode:
# - /usr/lib/x86_64-linux-gnu/ossl-modules/fips.so
# - /etc/ssl/fipsmodule.cnf
# - Modifications to /etc/ssl/openssl.conf
# FIPS provider status may be verified with the output of `openssl list -providers`:
#
#  Providers:
#    fips
#      name: OpenSSL Default Provider
#      version: 3.1.2
#      status: active
#
# Version 3.1.2 is special, it passed FIPS 140-3 certification
# and can produce a fips.so provider module.
# Provider can be loaded by any OpenSSL version >= 3.1.
# https://openssl-library.org/post/2025-03-11-fips-140-3/
ENV OPENSSL_VERSION=3.1.2

WORKDIR /tmp
RUN wget https://www.openssl.org/source/openssl-${OPENSSL_VERSION}.tar.gz && \
    tar xzf openssl-${OPENSSL_VERSION}.tar.gz && \
    cd openssl-${OPENSSL_VERSION} && \
    ./Configure enable-fips && \
    make -j$(nproc) && \
    mkdir -p /opt/openssl-fips && \
    mv "apps/openssl.cnf" "/opt/openssl-fips/openssl.cnf" && \
    mv "providers/fips.so" "/opt/openssl-fips/fips.so" && \
    mv "providers/fipsmodule.cnf" "/opt/openssl-fips/fipsmodule.cnf"

# Patching fipsmodule.cnf with a custom module location.
RUN cat >> /opt/openssl-fips/fipsmodule.cnf <<EOF
install-version = 1
module = /etc/ssl/fips.so
EOF

# Patching openssl.cnf to enable FIPS provider.
# Although documentation mentions setting "default_properties = fips=yes",
# we don't want to set it, as it will force FIPS mode
# for any OpenSSL usage in system (things will break).
#
# We will put fipsmodule.cnf to /etc/ssl in target containers
RUN cat >> /opt/openssl-fips/openssl.cnf <<EOF

.include /etc/ssl/fipsmodule.cnf

[openssl_init]
providers = provider_sect
ssl_conf = ssl_sect

[ssl_sect]
system_default = system_default_sect

[system_default_sect]
CipherString = DEFAULT:@SECLEVEL=2

[provider_sect]
fips = fips_sect
default = default_sect

[default_sect]
activate = 1

EOF

#
# QEMU user-mode emulators for ci/jobs/scripts/qemu_smoke.py. Not from apt: Ubuntu 24.04's QEMU 8.2.2 lacks upstream commit
# bbd5630a75e7 and crashes in its own code when the guest reads /proc/self/maps while another thread maps memory.
#
FROM base AS qemu
# Not QEMU_VERSION: user-mode QEMU reads that environment variable as -version (an emulated build would only print it).
ARG QEMU_RELEASE=11.1.3
ARG QEMU_SHA256=5a8289c7940dc77d3873c81a6c29ba3afe1446fc9d36e77fa1658cdbecb84b22
RUN apt-get update \
    && apt-get install --yes --no-install-recommends \
        build-essential \
        ca-certificates \
        libglib2.0-dev \
        ninja-build \
        pkg-config \
        python3 \
        python3-pip \
        python3-setuptools \
        python3-venv \
        wget \
        xz-utils \
        zlib1g-dev \
    && wget --waitretry 5 --retry-connrefused --retry-on-host-error --retry-on-http-error 403 --tries 10 \
        https://download.qemu.org/qemu-$QEMU_RELEASE.tar.xz \
    && echo "$QEMU_SHA256  qemu-$QEMU_RELEASE.tar.xz" | sha256sum --check \
    && tar -xJf qemu-$QEMU_RELEASE.tar.xz \
    && cd qemu-$QEMU_RELEASE \
    && ./configure --static --disable-system --disable-tools --disable-docs --disable-download \
        --target-list=ppc64le-linux-user,riscv64-linux-user,s390x-linux-user,loongarch64-linux-user \
    && make -j$(nproc) \
    && mkdir -p /opt/qemu/bin /opt/qemu/share/doc/qemu \
    && cp COPYING COPYING.LIB LICENSE ../qemu-$QEMU_RELEASE.tar.xz /opt/qemu/share/doc/qemu/ \
    && echo "Built from qemu-$QEMU_RELEASE.tar.xz in this directory by ci/docker/cctools/Dockerfile of https://github.com/ClickHouse/ClickHouse" > /opt/qemu/share/doc/qemu/SOURCE \
    && for arch in ppc64le riscv64 s390x loongarch64; do \
        install -s build/qemu-$arch /opt/qemu/bin/qemu-$arch-static && /opt/qemu/bin/qemu-$arch-static --version || exit 1; \
    done

FROM scratch
COPY --from=builder /cctools /cctools
COPY --from=builder /opt/gdb /opt/gdb
COPY --from=builder /opt/openssl-fips /opt/openssl-fips
COPY --from=qemu /opt/qemu /opt/qemu

# NOTE: this file should be kept in sync with other docker images, since they use COPY from this image
