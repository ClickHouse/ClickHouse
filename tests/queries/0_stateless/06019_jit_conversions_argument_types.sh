#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./06017_jit_functions_argument_type_pairs.lib
. "$CUR_DIR"/06017_jit_functions_argument_type_pairs.lib

# The compiled code of the conversions (`CAST` and `toT`) gives the same results as the interpreted one
# for different types of the argument and of the result.

function queries()
{
    local settings=$1
    local type
    local target
    local target_type
    local targets
    local other_targets

    for type in UInt8 Int16 UInt64 Int64 Float32 Float64 N_Int32
    do
        case $type in
            # The conversion of NaN or of an infinity to an integer is an error.
            Float*) targets="Float32 Float64 Bool"; other_targets="Float32 Float64" ;;
            *) targets="UInt8 Int8 UInt32 Int64 Float32 Float64 Bool"; other_targets="UInt16 Int64 Float64" ;;
        esac
        echo -n "SELECT 'conversions of $type', sum(cityHash64(toString(tuple("
        for target in $targets
        do
            # The conversion of NULL to a type that is not `Nullable` is an error.
            case $type in
                N_*) target_type="Nullable($target)" ;;
                *) target_type=$target ;;
            esac
            echo -n "least(CAST(least(a_$type, a_$type) AS $target_type) AS c_$target, c_$target), "
        done
        for target in $other_targets
        do
            echo -n "least(to$target(least(a_$type, a_$type)) AS t_$target, t_$target), "
        done
        echo "0)))) FROM ($source) $settings;"
    done

    for type in d_32 d_64
    do
        echo -n "SELECT 'conversions of $type', sum(cityHash64(toString(tuple("
        for target in Int32 Int64 Float32 Float64 Bool
        do
            echo -n "least(CAST($type AS $target) AS c_$target, c_$target), "
        done
        echo "least(toInt64($type) AS t_Int64, t_Int64), least(toFloat64($type) AS t_Float64, t_Float64))))) FROM ($source) $settings;"
    done
}

compare_compiled_with_interpreted
