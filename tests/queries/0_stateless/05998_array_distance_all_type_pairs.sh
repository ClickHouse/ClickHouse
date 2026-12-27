#!/usr/bin/env bash
# Tags: no-msan
# no-msan: its 202 queries take about 4 minutes in the CI MSan job; 06322_array_distance_type_pairs_without_own_loops runs a part of them under MSan

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The distance functions have their own loops only for a few pairs of types of array elements.
# Arrays of the other pairs of types are converted to the type of the result.
# For every pair of types, the distance must be the same (up to rounding) as the distance between the arrays
# that are converted by `CAST` in the query, when both arrays are in columns and when one of them is constant.

types=(UInt8 UInt16 UInt32 UInt64 Int8 Int16 Int32 Int64 BFloat16 Float32 Float64)

function is_float()
{
    [[ $1 == BFloat16 || $1 == Float32 || $1 == Float64 ]]
}

# 64-bit integers have no common type with floating-point numbers, and `UInt64` has no common type with signed integers.
function has_common_type()
{
    if [[ $1 == UInt64 || $1 == Int64 ]] && is_float "$2"; then return 1; fi
    if [[ $2 == UInt64 || $2 == Int64 ]] && is_float "$1"; then return 1; fi
    if [[ $1 == UInt64 && $2 == Int* ]] || [[ $2 == UInt64 && $1 == Int* ]]; then return 1; fi
    return 0
}

# The element `i` of the array in the row `number`.
function element()
{
    local hash="cityHash64(number, i, $2)"
    case "$1" in
        BFloat16) echo "toBFloat16($hash % 20000 / 16 - 600)" ;;
        Float32) echo "toFloat32($hash % 2000000 / 7 - 100000)" ;;
        Float64) echo "$hash % 2000000000 / 7 - 100000000" ;;
        *) echo "to$1($hash)" ;;
    esac
}

{
    # Arrays of different sizes, to cover the unrolled loops and the remaining elements. The arrays of the row 4 have 23 elements.
    echo "CREATE TABLE array_distance_all_type_pairs ENGINE = Memory AS SELECT number AS id, [0, 1, 7, 8, 23, 150][number % 6 + 1] AS size"
    seed=0
    for type in "${types[@]}"
    do
        seed=$((seed + 1))
        echo ", arrayMap(i -> $(element "$type" $seed), range(size)) AS x_$type"
        echo ", arrayMap(i -> $(element "$type" $((seed + 100))), range(size)) AS y_$type"
    done
    echo "FROM numbers(120);"

    for left in "${types[@]}"
    do
        for right in "${types[@]}"
        do
            has_common_type "$left" "$right" || continue

            with="WITH
                (a, b) -> [L1Distance(a, b), L2Distance(a, b), L2SquaredDistance(a, b), LinfDistance(a, b), LpDistance(a, b, 3), cosineDistance(a, b)] AS distances,
                (u, v) -> arrayAll((p, q) -> (isNaN(p) AND isNaN(q)) OR abs(p - q) <= if(toTypeName(p) = 'Float32', 1e-4, 1e-10) * greatest(abs(p), abs(q), 1), u, v) AS close,
                'Array(' || toTypeName(L2Distance(x, y)) || ')' AS converted"
            from="FROM (SELECT size, x_$left AS x, y_$right AS y FROM array_distance_all_type_pairs)"

            echo "$with
                SELECT '$left', '$right', toTypeName(L2Distance(x, y)), 'columns', count(),
                    countIf(close(distances(x, y), distances(CAST(x, converted), CAST(y, converted))))
                $from;"

            echo "$with,
                (SELECT x_$left FROM array_distance_all_type_pairs WHERE id = 4) AS const_x,
                (SELECT y_$right FROM array_distance_all_type_pairs WHERE id = 4) AS const_y
                SELECT '$left', '$right', toTypeName(L2Distance(x, y)), 'constants', count(),
                    countIf(close(distances(const_x, y), distances(CAST(const_x, converted), CAST(y, converted)))),
                    countIf(close(distances(x, const_y), distances(CAST(x, converted), CAST(const_y, converted))))
                $from WHERE size = 23;"
        done
    done

    echo "DROP TABLE array_distance_all_type_pairs;"
} | $CLICKHOUSE_CLIENT

# Arrays of different sizes, for a pair of types without its own loops.
$CLICKHOUSE_CLIENT --query "SELECT L2Distance(x, y) FROM (SELECT range(number % 3)::Array(Int32) AS x, range(3 - number % 3)::Array(Float32) AS y FROM numbers(5))" 2>&1 | grep -o -m1 SIZES_OF_ARRAYS_DONT_MATCH
$CLICKHOUSE_CLIENT --query "SELECT cosineDistance([1, 2, 3]::Array(Int32), y) FROM (SELECT range(number % 5)::Array(Float32) AS y FROM numbers(5))" 2>&1 | grep -o -m1 SIZES_OF_ARRAYS_DONT_MATCH
$CLICKHOUSE_CLIENT --query "SELECT LpDistance(x, [1, 2, 3]::Array(UInt16), 3) FROM (SELECT range(number % 5)::Array(BFloat16) AS x FROM numbers(5))" 2>&1 | grep -o -m1 SIZES_OF_ARRAYS_DONT_MATCH
