# rebuild in #33610
# docker build -t clickhouse/server-jepsen-test .
ARG FROM_TAG=latest
FROM clickhouse/test-base:$FROM_TAG

ENV DEBIAN_FRONTEND=noninteractive
ENV CLOJURE_VERSION=1.10.3.814

# arguments
ENV PR_TO_TEST=""
ENV SHA_TO_TEST=""

ENV NODES_USERNAME="root"
ENV NODES_PASSWORD=""
ENV TESTS_TO_RUN="8"
ENV TIME_LIMIT="30"

ENV KEEPER_NODE=""
ENV NEMESIS=""
ENV WORKLOAD=""
ENV WITH_LOCAL_BINARY=""
ENV RATE=""
ENV CONCURRENCY=""


# volumes
ENV NODES_FILE_PATH="/nodes.txt"
ENV TEST_OUTPUT="/test_output"

RUN mkdir -p "/root/.ssh"
RUN touch "/root/.ssh/known_hosts"

# install java
RUN apt-get update && apt-get install openjdk-21-jdk-headless libjna-java libjna-jni ssh gnuplot graphviz --yes --no-install-recommends \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/* /var/cache/debconf /tmp/*

# install clojure
RUN curl -O "https://download.clojure.org/install/linux-install-${CLOJURE_VERSION}.sh" && \
    chmod +x "linux-install-${CLOJURE_VERSION}.sh" && \
    bash "./linux-install-${CLOJURE_VERSION}.sh"

# install leiningen
ARG LEIN_VERSION=2.12.0
ARG LEIN_SCRIPT_SHA256=f8e1266c0c78c08bd4af6e111889ecc316c9dd56d1e8645bbee6c1703d351bc3
RUN curl -fsSL -o lein "https://raw.githubusercontent.com/technomancy/leiningen/${LEIN_VERSION}/bin/lein" \
    && echo "$LEIN_SCRIPT_SHA256  lein" | sha256sum --check --strict \
    && chmod +x ./lein \
    && mv ./lein /usr/bin

COPY run.sh /

CMD ["/bin/bash", "/run.sh"]
