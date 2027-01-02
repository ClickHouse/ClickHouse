# docker build -t clickhouse/clang-tidy-builder .
ARG FROM_TAG=latest
FROM clickhouse/binary-builder:${FROM_TAG}

# The plugin is loaded into the existing clang-tidy process. Build it against the same LLVM and Clang.
RUN version="$(dpkg-query -W -f='${Version}' clang-tidy-${LLVM_VERSION})" \
    && apt-get update \
    && apt-get install --yes --no-install-recommends \
        "libclang-${LLVM_VERSION}-dev=${version}" \
        "llvm-${LLVM_VERSION}-dev=${version}" \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/* /var/cache/debconf /tmp/*
