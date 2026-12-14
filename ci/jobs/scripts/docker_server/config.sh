#!/usr/bin/env bash

# Get current file directory
currentDir="$(dirname "$(readlink -f "${BASH_SOURCE[0]}")")"

# iterate over all directories in current path
clickhouseTests=$( find "$currentDir"/tests/ -maxdepth 1 -name 'clickhouse-*' -not -name 'clickhouse-scratch-*' -type d -exec basename {} \; )
keeperTests=$( find "$currentDir"/tests/ -maxdepth 1 -name 'keeper-*' -not -name 'keeper-scratch-*' -type d -exec basename {} \; )

# The default server image is built `FROM scratch`: no shell or coreutils inside, but it starts as root and
# prepares the directories like `entrypoint.sh`, so every server test runs on it. The tests must therefore
# not run programs other than `clickhouse` inside the container.
# The official-images `override-cmd` test supports single-binary images.
# `clickhouse-scratch-*` tests check what only the `FROM scratch` image guarantees: the behaviour of its
# entrypoint, `clickhouse docker-init`, where it differs from `entrypoint.sh`, and e.g. the standard Protobuf
# schemas, which images installed from a single binary with `clickhouse install` do not have.
clickhouseScratchOnlyTests=$( find "$currentDir"/tests/ -maxdepth 1 -name 'clickhouse-scratch-*' -type d -exec basename {} \; )
clickhouseScratchTests="override-cmd ${clickhouseTests} ${clickhouseScratchOnlyTests}"

# The `-scratch` Keeper image is built `FROM scratch` as well, with `clickhouse docker-init --keeper` as the entrypoint.
keeperScratchOnlyTests=$( find "$currentDir"/tests/ -maxdepth 1 -name 'keeper-scratch-*' -type d -exec basename {} \; )
keeperScratchTests="override-cmd clickhouse-scratch-no-shell ${keeperTests} ${keeperScratchOnlyTests}"

# The images without a shell cannot run the official-images global tests that assume a
# shell/coreutils are available. Mark these image variants as explicit so the
# runner uses only the imageTests listed below instead of adding global tests.
# Arch-suffixed local CI tags, including the un-suffixed `scratch` server image,
# are handled in docker_library.py.
explicitTests+=(
	['clickhouse/clickhouse-keeper:scratch']=1
)

imageTests+=(
	['clickhouse/clickhouse-server']="${clickhouseTests}"
	['clickhouse/clickhouse-keeper']="${keeperTests}"
	['clickhouse/clickhouse-keeper:scratch']="${keeperScratchTests}"
)
