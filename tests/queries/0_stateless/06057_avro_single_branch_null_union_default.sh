#!/usr/bin/env bash
# Tags: no-fasttest

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# One record whose field `u` is a union of the single branch `null`, and one whose `u` is a union of the single branch `long` holding 5.
NULL_ONLY='4f626a0102166176726f2e736368656d6188017b2274797065223a227265636f7264222c226e616d65223a2252222c226669656c6473223a5b7b226e616d65223a2275222c2274797065223a5b226e756c6c225d7d5d7d000000000000000000000000000000000002020000000000000000000000000000000000'
LONG_ONLY='4f626a0102166176726f2e736368656d6188017b2274797065223a227265636f7264222c226e616d65223a2252222c226669656c6473223a5b7b226e616d65223a2275222c2274797065223a5b226c6f6e67225d7d5d7d00000000000000000000000000000000000204000a00000000000000000000000000000000'

# The `null` branch takes the `DEFAULT` expression of the column, not the default of its type.
$CLICKHOUSE_LOCAL -q "SELECT u FROM format(Avro, 'u Int64 DEFAULT 7', unhex('$NULL_ONLY')) SETTINGS input_format_null_as_default = 1, input_format_defaults_for_omitted_fields = 1"
$CLICKHOUSE_LOCAL -q "SELECT u FROM format(Avro, 'u Nullable(Int64) DEFAULT 7', unhex('$NULL_ONLY')) SETTINGS input_format_null_as_default = 1, input_format_defaults_for_omitted_fields = 1"
$CLICKHOUSE_LOCAL -q "SELECT u FROM format(Avro, 'u Int64 DEFAULT 7', unhex('$LONG_ONLY')) SETTINGS input_format_null_as_default = 1, input_format_defaults_for_omitted_fields = 1"
