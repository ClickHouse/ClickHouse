# docker build -t clickhouse/ephyra-test .
#
# The image of the `Ephyra` jobs (ci/jobs/ephyra_job.py): a Rust toolchain to build the
# property-based testing harnesses in tests/ephyra at job time, curl for tests/ephyra/srv.sh,
# and python3 with requests for the job script and the coverage export.
FROM ubuntu:24.04

# Redirect apt to the mirror passed by CI (canonical default; see ci/praktika/docker.py).
ARG apt_archive="http://archive.ubuntu.com"
ARG apt_ports_archive="http://ports.ubuntu.com"
RUN find /etc/apt -type f \( -name '*.list' -o -name '*.sources' \) -print0 | xargs -0 -r sed -i \
        -e "s|http://archive.ubuntu.com|$apt_archive|g" \
        -e "s|https://archive.ubuntu.com|$apt_archive|g" \
        -e "s|http://ports.ubuntu.com|$apt_ports_archive|g" \
        -e "s|https://ports.ubuntu.com|$apt_ports_archive|g"

RUN apt-get update \
    && env DEBIAN_FRONTEND=noninteractive apt-get install --yes --no-install-recommends \
        ca-certificates curl wget git gcc libc6-dev python3 python3-requests tar zstd \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/* /var/cache/debconf /tmp/*

# The harnesses build with the stable toolchain this pins (Cargo.lock pins the crates).
# CARGO_HOME is world-writable so the job's non-root user can fill the registry cache.
ARG RUST_VERSION=1.100.1
ENV RUSTUP_HOME=/opt/rustup CARGO_HOME=/opt/cargo PATH=/opt/cargo/bin:$PATH
RUN curl -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal --default-toolchain ${RUST_VERSION} --no-modify-path \
    && chmod -R a+rwX /opt/rustup /opt/cargo \
    && cargo --version
