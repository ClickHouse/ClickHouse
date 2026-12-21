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
#
# libc6-s390x-cross is the C library that the s390x servers of ci/jobs/fast_test_qemu.py run with. The one the build links
# against (contrib/sysroot) is glibc 2.27 without the NSS modules, where a server cannot resolve `localhost`; since
# glibc 2.34 the `files` and `dns` services are a part of libc.so.6. The package puts it under /usr/s390x-linux-gnu;
# the links below give the dynamic loader and the libraries the paths they have on an s390x machine, so that QEMU runs
# an s390x binary without a path prefix or an explicit loader, both of which change what the binary sees.
RUN apt-get update \
    && apt-get -o Dpkg::Options::="--force-overwrite" -o APT::Get::Upgrade-By-Source-Package=false install --yes \
        binutils-dev \
        build-essential \
        zlib1g-dev \
        libzstd-dev \
        libc6-s390x-cross \
        python3-boto3 \
        pigz \
        zstd \
        zip \
        bolt-${LLVM_VERSION} \
    && ln -sf /usr/bin/llvm-profdata-${LLVM_VERSION} /usr/bin/llvm-profdata \
    && ln -sf /usr/bin/llvm-cov-${LLVM_VERSION} /usr/bin/llvm-cov \
    && ln -sf /usr/bin/llvm-bolt-${LLVM_VERSION} /usr/bin/llvm-bolt \
    && ln -sf /usr/bin/merge-fdata-${LLVM_VERSION} /usr/bin/merge-fdata \
    && ln -s /usr/s390x-linux-gnu/lib/ld64.so.1 /lib/ld64.so.1 \
    && ln -s /usr/s390x-linux-gnu/lib /lib/s390x-linux-gnu \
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
ARG TOOLCHAIN_COMMIT=d5f0d847a2a2b4f5752901c8ca5e9dca147f8036
# S3 directory of that commit's artifacts. Praktika owns the prefix layout and
# has changed it, so the location is pinned next to the commit instead of being
# spelled from it; update_toolchain_dockerfile.py rewrites both lines together.
ARG TOOLCHAIN_S3_DIR=REFs/master/d5f0d847a2a2b4f5752901c8ca5e9dca147f8036/optimizetoolchain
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

ARG GO_VERSION=1.19.10
# We needed go for clickhouse-diagnostics (it is not used anymore)
RUN arch=${TARGETARCH:-amd64} \
    && curl -Lo /tmp/go.tgz "https://go.dev/dl/go${GO_VERSION}.linux-${arch}.tar.gz" \
    && tar -xzf /tmp/go.tgz -C /usr/local/ \
    && rm /tmp/go.tgz

ENV PATH="$PATH:/usr/local/go/bin"
ENV GOPATH=/workdir/go
ENV GOCACHE=/workdir/

# toolchain and SDK for Darwin
RUN curl -sL -O https://github.com/phracker/MacOSX-SDKs/releases/download/11.3/MacOSX11.0.sdk.tar.xz \
  && mkdir -p /build/cmake/toolchain/darwin-x86_64 \
  && tar xJf /MacOSX11.0.sdk.tar.xz -C /build/cmake/toolchain/darwin-x86_64 --strip-components=1 \
  && ln -sf darwin-x86_64 /build/cmake/toolchain/darwin-aarch64 \
  && rm /MacOSX11.0.sdk.tar.xz

# Emscripten SDK for the experimental WebAssembly build (see the `OS_WASM` arms in cmake/).
# The version has to match the one the wasm64 target is verified with.
ARG EMSDK_VERSION=6.0.5
RUN curl -fsSL "https://github.com/emscripten-core/emsdk/archive/refs/tags/${EMSDK_VERSION}.tar.gz" | tar -xzf - -C /opt \
  && mv "/opt/emsdk-${EMSDK_VERSION}" /opt/emsdk \
  && /opt/emsdk/emsdk install "${EMSDK_VERSION}" \
  && /opt/emsdk/emsdk activate "${EMSDK_VERSION}" \
  && rm -rf /opt/emsdk/downloads

ENV EMSDK=/opt/emsdk
ENV PATH="$PATH:/opt/emsdk/upstream/emscripten"

# Node.js for the wasm64 smoke test (see build_clickhouse.py). Emscripten 6 emits
# Memory64 code, and its generated startup script refuses engines older than Node.js 24.
ARG NODE_VERSION=24.19.0
RUN case "${TARGETARCH}" in \
      amd64) NODE_ARCH=x64 ;; \
      arm64) NODE_ARCH=arm64 ;; \
      *) echo "Unsupported TARGETARCH: ${TARGETARCH}" && exit 1 ;; \
    esac \
  && curl -fsSL "https://nodejs.org/dist/v${NODE_VERSION}/node-v${NODE_VERSION}-linux-${NODE_ARCH}.tar.xz" | tar -xJf - -C /opt \
  && ln -sf "/opt/node-v${NODE_VERSION}-linux-${NODE_ARCH}/bin/node" /usr/local/bin/node

# Pre-generate the wasm64 variant of the Emscripten system libraries. `-sMEMORY64`,
# `-fwasm-exceptions` and `-pthread` are ABI flags applied to every translation unit,
# and the link settings select startup objects (`-sPROXY_TO_PTHREAD` links
# `crt1_proxy_main.o` instead of `crt1.o`). The optimization level at the link selects
# library variants too: an unoptimized link picks the `-debug` builds of libc, libc++
# and the stubs (`libstubs-debug.a`), while the `-O3 ... -g0` CI link needs the release
# ones (`libstubs.a`, `libc-mt.a`, ...). `emcc` compiles whatever the link needs
# lazily at first use into its cache, and building libc, libc++ and friends would
# cost the CI link several minutes - so the link flags here mirror the `clickhouse`
# link. Keep them in sync with the `add_link_options` in the `OS_WASM` branch of
# cmake/target.cmake plus the RelWithDebInfo optimization flags.
RUN echo 'int main() { return 0; }' > /tmp/em_prewarm.cpp \
  && em++ -O3 -sMEMORY64=1 -fwasm-exceptions -pthread \
      -sSTACK_SIZE=8388608 -sINITIAL_MEMORY=2147483648 -sALLOW_MEMORY_GROWTH=1 -sMAXIMUM_MEMORY=17179869184 \
      -g0 -sPROXY_TO_PTHREAD=1 -sEXIT_RUNTIME=1 \
      /tmp/em_prewarm.cpp -o /tmp/em_prewarm.js \
  && rm -f /tmp/em_prewarm.*

# Pre-warming cannot cover everything: the link also writes `symbol_lists/<hash>.json`
# cache entries whose hash covers the resolved settings, and some settings are derived
# from the program being linked (e.g. `MAIN_READS_PARAMS`, from the signature of `main`),
# so the real `clickhouse` link misses the entry the trivial program above cached and
# generates its own. The build in CI runs as an unprivileged user, hence the cache has
# to be writable for it.
RUN chmod -R a+rwX /opt/emsdk/upstream/emscripten/cache

ARG CLANG_TIDY_SHA1=3880541496c7ce0d2e2830d2f525375078fe0b1f
RUN curl -Lo /usr/bin/clang-tidy-cache.py \
        "https://raw.githubusercontent.com/matus-chochlik/ctcache/$CLANG_TIDY_SHA1/src/ctcache/clang_tidy_cache.py" \
    && chmod +x /usr/bin/clang-tidy-cache.py

COPY clang-tidy-cache.sh /usr/bin/clang-tidy-cache
