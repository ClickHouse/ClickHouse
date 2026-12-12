# docker build -t clickhouse/binary-builder .
ARG CCTOOLS_TAG
ARG FROM_TAG
FROM clickhouse/cctools:${CCTOOLS_TAG} AS cctools
FROM clickhouse/fasttest:$FROM_TAG
ARG TARGETARCH
ENV CC=clang-${LLVM_VERSION}
ENV CXX=clang++-${LLVM_VERSION}

#non-functional change

COPY --from=cctools /cctools /cctools
# QEMU user-mode emulators for ci/jobs/scripts/qemu_smoke.py
COPY --from=cctools /opt/qemu/ /usr/local/

# We need OpenSSL FIPS in permissive mode for build on MasterCI
COPY --from=cctools \
  /opt/openssl-fips/openssl.cnf \
  /opt/openssl-fips/fipsmodule.cnf \
  /opt/openssl-fips/fips.so \
  \
  /etc/ssl/

# Refresh the kitware GPG key inherited from fasttest base image, it may be stale
RUN curl -s https://apt.kitware.com/keys/kitware-archive-latest.asc | gpg --dearmor - > /etc/apt/trusted.gpg.d/kitware.gpg

# clang-tidy and llvm come from the fasttest image. Upgrading them here (apt would also do it for the packages of
# bolt's source package) stores a second copy of LLVM in this layer whenever apt.llvm.org has rebuilt them.
RUN apt-get update \
    && apt-get -o Dpkg::Options::="--force-overwrite" -o APT::Get::Upgrade-By-Source-Package=false install --yes \
        binutils-dev \
        build-essential \
        zlib1g-dev \
        libzstd-dev \
        python3-boto3 \
        pigz \
        zstd \
        zip \
        bolt-${LLVM_VERSION} \
    && ln -sf /usr/bin/llvm-profdata-${LLVM_VERSION} /usr/bin/llvm-profdata \
    && ln -sf /usr/bin/llvm-cov-${LLVM_VERSION} /usr/bin/llvm-cov \
    && ln -sf /usr/bin/llvm-bolt-${LLVM_VERSION} /usr/bin/llvm-bolt \
    && ln -sf /usr/bin/merge-fdata-${LLVM_VERSION} /usr/bin/merge-fdata \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/* /var/cache/debconf /tmp/*

# mingw-w64 installs the Win32 API headers and the CRT import libraries under
# /usr/x86_64-w64-mingw32, which is where cmake/windows/toolchain-x86_64.cmake looks for them.
# Only the headers and import libraries are used: the compiler, linker and C++ runtime all come
# from our own clang/lld and contrib/llvm-project.
#
# It cannot come from this distribution's repository: Ubuntu 24.04 ships mingw-w64 11, whose
# headers and `libmsvcrt.a` lack the `_l`-suffixed per-locale CRT functions (`_iswctype_l`, ...)
# that the libc++ 22 locale support calls. Take the packages from a newer Ubuntu instead: both
# are data-only `all`-architecture packages (headers and import libraries, no host binaries)
# depending only on each other, so they install cleanly on any base.
#
# Two sources per file, both verified against the same SHA-256 pins below: the Ubuntu archive
# pool (fast, but the URL disappears once the package is superseded in its release) and
# Launchpad's permanent per-file archive `launchpadlibrarian.net` (unaffected by the package
# being superseded, but intermittently answers 503), with retries on both.
RUN fetch() { \
        curl -fsSL --connect-timeout 10 --retry 5 --retry-all-errors -o "$1" "$2" \
        || curl -fsSL --connect-timeout 10 --retry 5 --retry-all-errors -o "$1" "$3"; \
    } \
    && fetch /tmp/mingw-w64-common.deb \
        "http://archive.ubuntu.com/ubuntu/pool/universe/m/mingw-w64/mingw-w64-common_13.0.0-2ubuntu1_all.deb" \
        "https://launchpadlibrarian.net/847416730/mingw-w64-common_13.0.0-2ubuntu1_all.deb" \
    && fetch /tmp/mingw-w64-x86-64-dev.deb \
        "http://archive.ubuntu.com/ubuntu/pool/universe/m/mingw-w64/mingw-w64-x86-64-dev_13.0.0-2ubuntu1_all.deb" \
        "https://launchpadlibrarian.net/847416735/mingw-w64-x86-64-dev_13.0.0-2ubuntu1_all.deb" \
    && printf '%s\n' \
        "da9b2cb14134ca0ef3a31302df50295a2dd6fee7aa4fd888b11c6f72f8ab939e /tmp/mingw-w64-common.deb" \
        "da40b9e2ae89d98d44b547a9e4fd01862858edb176bade9f12ad143e7ae7efe4 /tmp/mingw-w64-x86-64-dev.deb" \
      | sha256sum -c \
    && dpkg -i /tmp/mingw-w64-common.deb /tmp/mingw-w64-x86-64-dev.deb \
    && rm /tmp/mingw-w64-common.deb /tmp/mingw-w64-x86-64-dev.deb

# Wine, to run the `clickhouse.exe` the Windows cross-build just produced. Nothing else in the
# image needs it, and it is installed on `amd64` only: an `x86_64` PE needs an `x86_64` host, and
# the ARM build of Wine ships no `x86` emulator, so there it would be dead weight.
#
# `wine` rather than `wine64` alone, and without recommends. `wine64` is only the loader and the
# DLLs - it installs nothing into `PATH` - so the launcher has to come from `wine`, whose
# dependency is satisfied by `wine64` on `amd64`; without recommends apt does not additionally
# pull the i386 multiarch half, which a 64-bit PE does not need.
RUN if [ "$TARGETARCH" = "amd64" ]; then \
        apt-get update \
        && apt-get install --yes --no-install-recommends --verbose-versions wine \
        && apt-get clean \
        && rm -rf /var/lib/apt/lists/* /var/cache/debconf /tmp/*; \
    fi

# Optional PGO+BOLT optimized toolchain override
ARG TOOLCHAIN_COMMIT=842c354337b638c73da75ffdf8560112df9919b9
# S3 directory of that commit's artifacts. Praktika owns the prefix layout and
# has changed it, so the location is pinned next to the commit instead of being
# spelled from it; update_toolchain_dockerfile.py rewrites both lines together.
ARG TOOLCHAIN_S3_DIR=REFs/master/842c354337b638c73da75ffdf8560112df9919b9/optimizetoolchain
RUN if [ "$TOOLCHAIN_COMMIT" != "none" ]; then \
    arch=${TARGETARCH:-amd64} && \
    case $arch in \
        amd64) tarch=amd64 ;; \
        arm64) tarch=aarch64 ;; \
    esac && \
    curl -fsSL "https://clickhouse-builds.s3.amazonaws.com/${TOOLCHAIN_S3_DIR}/build_toolchain_pgo_bolt_${tarch}/clang-pgo-bolt.tar.zst" \
      | zstd -d | tar -xf - -C /usr/local/ && \
    echo "Installed PGO+BOLT toolchain from commit ${TOOLCHAIN_COMMIT}" \
    ; fi

# Optional PGO+BOLT profiles for ClickHouse binary optimization
# Set CLICKHOUSE_PROFILES_COMMIT to a master commit SHA to download pre-collected profiles.
# Set to "none" (default) to skip — profiles are opt-in.
ARG CLICKHOUSE_PROFILES_COMMIT=none
RUN if [ "$CLICKHOUSE_PROFILES_COMMIT" != "none" ]; then \
    arch=${TARGETARCH:-amd64} && \
    case $arch in \
        amd64) tarch=amd64 ;; \
        arm64) tarch=aarch64 ;; \
    esac && \
    mkdir -p /opt/clickhouse-profiles && \
    for profile in clickhouse-pgo.profdata.zst clickhouse-bolt.fdata.zst; do \
        url="https://clickhouse-builds.s3.amazonaws.com/REFs/master/${CLICKHOUSE_PROFILES_COMMIT}/optimizeclickhouse/collect_clickhouse_profiles_pgo_bolt_${tarch}/${profile}" && \
        if curl -fsSL -o "/opt/clickhouse-profiles/${profile}" "$url"; then \
            zstd -d --rm "/opt/clickhouse-profiles/${profile}" && \
            echo "Downloaded ${profile}" ; \
        else \
            echo "Profile ${profile} not available (optional)" ; \
        fi ; \
    done \
    ; fi

# Architecture of the image when BuildKit/buildx is used
ARG NFPM_VERSION=2.20.0
RUN arch=${TARGETARCH:-amd64} \
    && curl -Lo /tmp/nfpm.deb "https://github.com/goreleaser/nfpm/releases/download/v${NFPM_VERSION}/nfpm_${arch}.deb" \
    && dpkg -i /tmp/nfpm.deb \
    && rm /tmp/nfpm.deb

ARG CLANG_TIDY_SHA1=3880541496c7ce0d2e2830d2f525375078fe0b1f
RUN curl -Lo /usr/bin/clang-tidy-cache.py \
        "https://raw.githubusercontent.com/matus-chochlik/ctcache/$CLANG_TIDY_SHA1/src/ctcache/clang_tidy_cache.py" \
    && chmod +x /usr/bin/clang-tidy-cache.py

COPY clang-tidy-cache.sh /usr/bin/clang-tidy-cache
