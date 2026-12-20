#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./06017_jit_functions_argument_type_pairs.lib
. "$CUR_DIR"/06017_jit_functions_argument_type_pairs.lib

# The compiled code of the comparison functions gives the same results as the interpreted one
# for different pairs of the types of the arguments.

function queries()
{
    local settings=$1
    local function
    local type
    local target
    local pairs

    # Every pair of six types for one comparison: the type in which the values are compared depends on both of them.
    pairs=()
    for type in UInt8 UInt64 Int8 Int64 Float32 Float64
    do
        for target in UInt8 UInt64 Int8 Int64 Float32 Float64
        do
            pairs+=("$type:$target")
        done
    done
    query_of_pairs less "$settings" "${pairs[@]}"

    for function in equals notEquals greater lessOrEquals greaterOrEquals isNotDistinctFrom isDistinctFrom
    do
        query_of_pairs "$function" "$settings" UInt8:UInt32 Int16:UInt64 Int64:Float64 Float32:UInt16
    done
}

compare_compiled_with_interpreted
