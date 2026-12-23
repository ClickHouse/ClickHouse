#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An interactive session of `clickhouse-local` that ends at once, while the background loader of
# the predictive autocomplete model is still starting its query. The loader has to be gone before
# the application shuts its context down: otherwise it runs the query on databases that are being
# destroyed. `clickhouse-local` does not load the suggestions when the dialect is not `clickhouse`,
# so with another dialect nothing else delays the cleanup: every such run ended with a segmentation
# fault in the thread of the loader or did not end at all (`02833_local_with_dialect` showed it
# with the PRQL dialect).

for _ in {1..3}
do
    output=$(echo "exit" | timeout 120 ${CLICKHOUSE_LOCAL} --query "print 1" --dialect kusto --enable_kusto_dialect 1 --interactive 2>&1)
    code=$?
    echo "exit code: $code"
    # The last line is the goodbye message, which depends on the date.
    echo "$output" | sed '$d'
    # One failure is enough: it may be a run that waits for the watchdog.
    [ "$code" -eq 0 ] || break
done
