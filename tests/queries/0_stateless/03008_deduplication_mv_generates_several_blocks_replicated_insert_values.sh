#!/usr/bin/env bash
# Tags: long, no-fasttest, no-object-storage, no-flaky-check, no-msan
# Tag no-flaky-check -- not compatible with ThreadFuzzer

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)

# shellcheck disable=SC2034
INSERT_METHODS="InsertValues"
# shellcheck source=./03008_deduplication_mv_generates_several_blocks_replicated.sh
. "$CURDIR"/03008_deduplication_mv_generates_several_blocks_replicated.sh
