#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `allow_experimental_part_aggregation_cache` is an experimental setting, so a server with
# `allow_feature_tier = 1` (experimental settings disabled) must refuse to enable it.

$CLICKHOUSE_LOCAL --query "SELECT tier FROM system.settings WHERE name = 'allow_experimental_part_aggregation_cache'"

$CLICKHOUSE_LOCAL --query "SET allow_experimental_part_aggregation_cache = 1" -- --allow_feature_tier=1 2>&1 | grep -q 'READONLY' && echo 'READONLY'
$CLICKHOUSE_LOCAL --query "SELECT 1 SETTINGS allow_experimental_part_aggregation_cache = 1" -- --allow_feature_tier=1 2>&1 | grep -q 'READONLY' && echo 'READONLY'
$CLICKHOUSE_LOCAL --query "SELECT 1 SETTINGS allow_experimental_part_aggregation_cache = 1" -- --allow_feature_tier=0
