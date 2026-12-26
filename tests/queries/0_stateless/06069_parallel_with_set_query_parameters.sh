#!/usr/bin/env bash

# The subqueries of a `PARALLEL WITH` query run in different threads, and each `SET param_name = value`
# of them writes to the query parameters of the same session context. It was a data race that corrupted
# the map, which led to a segmentation fault either in `SET` or in the next query of the session.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

url="${CLICKHOUSE_URL}&session_id=${CLICKHOUSE_DATABASE}_session&max_threads=8"

iterations=10
subqueries=8
parameters=32

# The parameters have different names in every query, so every `SET` inserts into the map and makes it grow.
for i in $(seq 1 $iterations)
do
    query=""
    for j in $(seq 1 $subqueries)
    do
        [ -n "$query" ] && query+=" PARALLEL WITH "
        query+="SET"
        for k in $(seq 1 $parameters)
        do
            [ "$k" -gt 1 ] && query+=","
            query+=" param_p_${i}_${j}_${k} = 'value_${i}_${j}_${k}'"
        done
    done
    ${CLICKHOUSE_CURL} -sS "$url" -d "$query"
done

# All the parameters are set and have the right values.
query="SELECT"
for i in $(seq 1 $iterations)
do
    for j in $(seq 1 $subqueries)
    do
        for k in $(seq 1 $parameters)
        do
            query+=" {p_${i}_${j}_${k}:String} = 'value_${i}_${j}_${k}' AND"
        done
    done
done
query+=" 1"
${CLICKHOUSE_CURL} -sS "$url" -d "$query"
