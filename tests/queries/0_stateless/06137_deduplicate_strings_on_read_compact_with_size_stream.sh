#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh
# shellcheck source=./06137_deduplicate_strings_on_read.lib
. "$CURDIR"/06137_deduplicate_strings_on_read.lib

test_deduplicate_strings_on_read with_size_stream 1000000000000
