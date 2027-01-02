#!/usr/bin/env bash
# Tags: long, zookeeper, no-fasttest, no-shared-merge-tree, no-azure-blob-storage, no-s3-storage, no-msan, no-simple-replicated-merge-tree
# Tag no-simple-replicated-merge-tree: the test checks the cache of the deduplication hashes of asynchronous inserts of `ReplicatedMergeTree` (`AsyncInsertCacheSize`)

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# We should have correct env vars from shell_config.sh to run this test
python3 "$CURDIR"/02481_async_insert_dedup.python ReplicatedMergeTree token
