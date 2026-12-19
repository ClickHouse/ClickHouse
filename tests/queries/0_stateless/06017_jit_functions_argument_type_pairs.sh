#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./06017_jit_functions_argument_type_pairs.lib
. "$CUR_DIR"/06017_jit_functions_argument_type_pairs.lib

# The compiled code of the arithmetic functions gives the same results as the interpreted one
# for different pairs of the types of the arguments.

function queries()
{
    local settings=$1
    local function

    for function in plus minus multiply divide
    do
        query_of_pairs "$function" "$settings" UInt8:UInt32 Int16:Int64 UInt32:Float64 Int16:UInt8 Float64:Int64 Float32:Float32
    done

    for function in least greatest midpoint
    do
        query_of_pairs "$function" "$settings" UInt8:UInt32 Int16:Int64 UInt32:Float64 Int16:UInt8 Float32:Float32 UInt64:UInt16
    done
}

compare_compiled_with_interpreted
