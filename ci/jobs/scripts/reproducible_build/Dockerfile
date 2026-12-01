# The image of the second build of the reproducibility check (see ci/jobs/reproducible_build.py): another Linux
# distribution than the builder image (Debian instead of Ubuntu), with the toolchain of the builder image.
#
# The compilers (the optimized toolchain in /usr/local and the LLVM of the distribution), CMake, the assemblers, Rust and
# the PGO and BOLT profiles are copied from the builder image to the same paths: they are inputs of the build (their
# versions and paths are in the binary, for example in `system.build_options`), and the packages of another distribution
# would be other versions. Everything else comes from Debian: the C library, the shell and the core utilities, Ninja,
# Perl, Python and Git. The shared libraries of the copied tools are found through a directory that `ld.so` searches
# after the ones of Debian, so that the programs of Debian keep using the libraries of Debian.
ARG BUILDER
FROM ${BUILDER} AS builder

# Everything to copy, under /export at the same paths.
RUN set -e \
    && mkdir -p /export/usr/lib /export/usr/bin /export/usr/share /export/usr/local/lib/toolchain /export/opt \
    && cp -a /usr/lib/llvm-* /export/usr/lib/ \
    && for link in /usr/bin/*; do \
           if [ -L "$link" ] && readlink -f "$link" | grep -q '^/usr/lib/llvm-'; then \
               cp -P "$link" /export/usr/bin/; \
           fi; \
       done \
    && mkdir -p /opt/clickhouse-profiles && cp -a /opt/clickhouse-profiles /export/opt/ \
    && cd /usr/local \
    && find bin lib -maxdepth 1 \( -name 'clang*' -o -name 'ld*.lld' -o -name 'lld*' -o -name 'llvm-*' -o -name 'merge-fdata' \
           -o -name 'perf2bolt' -o -name 'wasm-ld' -o -name 'libbolt_rt_*' \) -print0 \
       | xargs -0 --no-run-if-empty cp -a --parents -t /export/usr/local \
    && cd / \
    && cp -a /usr/bin/cmake /usr/bin/nasm /usr/bin/yasm /export/usr/bin/ \
    && cp -a /usr/share/cmake-* /export/usr/share/ \
    && for binary in /usr/lib/llvm-*/bin/* /export/usr/local/bin/* /usr/bin/cmake /usr/bin/nasm /usr/bin/yasm; do \
           ldd "$binary" 2>/dev/null | awk '$2 == "=>" && $3 ~ /^\// {print $3}'; \
       done | sort -u \
       | grep -v -E '/(libc|libm|libpthread|libdl|librt|libresolv|ld-linux[^/]*)\.so' \
       | xargs -I{} cp -L {} /export/usr/local/lib/toolchain/

FROM debian:trixie-slim@sha256:8aa5a7bf5a1955bddbe7d74fcdd0b91ab30e74362a8b73af672b0481b35b44a0

ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update \
    && apt-get install --yes --no-install-recommends \
        ca-certificates \
        file \
        git \
        libfaketime \
        ninja-build \
        perl \
        python3 \
        tzdata \
        util-linux \
        xz-utils \
        zstd \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /export/ /
COPY --from=builder /rust/ /rust/

RUN set -e \
    && echo /usr/local/lib/toolchain > /etc/ld.so.conf.d/zz-toolchain.conf \
    && ldconfig \
    && git config --system --add safe.directory '*' \
    && ln -s /usr/lib/*/faketime/libfaketimeMT.so.1 /usr/local/lib/libfaketimeMT.so.1 \
    && for tool in /usr/bin/clang-[0-9]* /usr/bin/ld.lld-[0-9]* /usr/bin/cmake /usr/bin/nasm /usr/bin/yasm; do \
           "$tool" --version > /dev/null; \
       done

ENV RUSTUP_HOME=/rust/rustup
ENV CARGO_HOME=/rust/cargo
ENV PATH="/rust/cargo/bin:${PATH}"
