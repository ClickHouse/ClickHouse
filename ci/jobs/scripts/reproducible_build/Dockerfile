# The image of the second build of the reproducibility check (see ci/jobs/reproducible_build.py): another Linux
# distribution than the builder image (Debian instead of Ubuntu), with the toolchain of the builder image.
#
# The compilers (the optimized toolchain in /usr/local and the LLVM of the distribution), CMake, Rust and the PGO and BOLT
# profiles are copied from the builder image: they are inputs of the build (their versions and paths are in the binary,
# for example in `system.build_options`), and the packages of another distribution would be other versions. They keep
# their paths, except the optimized toolchain, which the build uses: it is installed in /opt/relocated-toolchain, and
# /usr/local/bin has links to its programs. The build calls the compiler by the same path, but the compiler finds its
# own headers (the resource directory: `stddef.h`, `immintrin.h`, ...) next to the real location of its executable, so
# their paths differ, as between two installations of one compiler. Everything else comes from Debian: the C library, the shell and the core utilities, Ninja, Perl, Python, Git
# and GCC. The shared libraries of the copied tools are found through a directory that `ld.so` searches after the ones
# of Debian, so that the programs of Debian keep using the libraries of Debian.
ARG BUILDER
FROM ${BUILDER} AS builder

# Everything to copy, under /export at the same paths.
RUN set -e \
    && mkdir -p /export/usr/lib /export/usr/bin /export/usr/share /export/usr/local/lib/toolchain /export/opt/relocated-toolchain \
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
       | xargs -0 --no-run-if-empty cp -a --parents -t /export/opt/relocated-toolchain \
    && cd / \
    && cp -a /usr/bin/cmake /export/usr/bin/ \
    && cp -a /usr/share/cmake-* /export/usr/share/ \
    && for binary in /usr/lib/llvm-*/bin/* /export/opt/relocated-toolchain/bin/* /usr/bin/cmake; do \
           ldd "$binary" 2>/dev/null | awk '$2 == "=>" && $3 ~ /^\// {print $3}'; \
       done | sort -u \
       | grep -v -E '/(libc|libm|libpthread|libdl|librt|libresolv|ld-linux[^/]*)\.so' \
       | xargs -I{} cp -L {} /export/usr/local/lib/toolchain/

FROM debian:trixie-slim@sha256:8aa5a7bf5a1955bddbe7d74fcdd0b91ab30e74362a8b73af672b0481b35b44a0

# `gcc` and `libc6-dev` are for Cargo: it links the build scripts and the procedural macros of the Rust libraries for the
# host with `cc` and the C library of the distribution. These programs run during the build and are not parts of the
# binaries.
ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update \
    && apt-get install --yes --no-install-recommends \
        ca-certificates \
        file \
        gcc \
        git \
        libc6-dev \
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
    && mkdir -p /usr/local/bin \
    && for tool in /opt/relocated-toolchain/bin/*; do \
           ln -s "$tool" /usr/local/bin/; \
       done \
    && for tool in /usr/bin/clang-[0-9]* /usr/bin/ld.lld-[0-9]* /usr/local/bin/clang-[0-9]* /usr/bin/cmake; do \
           "$tool" --version > /dev/null; \
       done \
    && for compiler in /usr/local/bin/clang-[0-9]*; do \
           case "$("$compiler" -print-resource-dir)" in \
               /opt/relocated-toolchain/*) ;; \
               *) echo "$compiler does not use the resource directory of the relocated toolchain"; exit 1 ;; \
           esac; \
       done

ENV RUSTUP_HOME=/rust/rustup
ENV CARGO_HOME=/rust/cargo
ENV PATH="/rust/cargo/bin:${PATH}"

# The build runs with `libfaketime` preloaded into every process (see `VARIED_ENVIRONMENT` in
# ci/jobs/reproducible_build.py). The library initializes itself on the first call of a time function, and in `rustc`
# that call is made by jemalloc in the middle of its own initialization: if the library allocates memory there, the
# process waits for itself forever. The library allocates in two places. One is the setup of its shared memory, which
# the build switches off (`FAKETIME_DISABLE_SHM`). The other is the lookup of the functions that this C library does not
# have (`dlsym` allocates the message of the error): they are listed here, and the build passes the list in
# `FAKETIME_IGNORE_SYMBOLS`. Then the tools are checked to run with the library, the time to be shifted, and the times of
# files to be left as they are (`NO_FAKE_STAT`): the time that a program sets on a file is the time that every program
# reads. Cargo depends on that to see that the Rust libraries are up to date.
RUN set -e \
    && LD_PRELOAD=/usr/local/lib/libfaketimeMT.so.1 FAKETIME_DEBUG_DLSYM=1 /usr/bin/date 2>&1 > /dev/null \
       | sed -n 's/^\[FAKETIME_DEBUG_DLSYM\] Cannot find symbol: //p' | paste -sd, > /usr/local/lib/libfaketime-ignore-symbols \
    && export FAKETIME_IGNORE_SYMBOLS="$(cat /usr/local/lib/libfaketime-ignore-symbols)" FAKETIME_DISABLE_SHM=1 \
           NO_FAKE_STAT=1 FAKETIME=+1d LD_PRELOAD=/usr/local/lib/libfaketimeMT.so.1 \
    && for tool in /usr/bin/clang-[0-9]* /usr/bin/ld.lld-[0-9]* cmake ninja rustc cargo python3 perl git; do \
           timeout 60 "$tool" --version > /dev/null || { echo "$tool does not run with libfaketime"; exit 1; }; \
       done \
    && if [ "$(date +%s)" -le "$(($(LD_PRELOAD= date +%s) + 80000))" ]; then echo "libfaketime does not shift the time"; exit 1; fi \
    && touch -d @1000000000 /tmp/set && cp -p /tmp/set /tmp/copy \
    && python3 -c 'import shutil; shutil.copy2("/tmp/set", "/tmp/copy2")' \
    && times="$(stat -c %Y /tmp/set /tmp/copy /tmp/copy2 | tr '\n' ' ')$(perl -e 'print((stat("/tmp/copy2"))[9])')" \
    && if [ "$times" != "1000000000 1000000000 1000000000 1000000000" ]; then \
           echo "libfaketime changes the times of files: $times"; exit 1; \
       fi \
    && rm /tmp/set /tmp/copy /tmp/copy2
