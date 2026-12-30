#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The error for an unknown HTTP path suggests the closest handler created with `CREATE HANDLER`, not only
# the built-in ones. Handlers are global, so every URL contains the database name, and each check prints
# only whether its own expected hint is in the response.

BASE="${CLICKHOUSE_PORT_HTTP_PROTO}://${CLICKHOUSE_HOST}:${CLICKHOUSE_PORT_HTTP}"
DB="${CLICKHOUSE_DATABASE}"
HANDLERS="exact prefix regexp proto post two svc self cmp pfx p3 p2 qs ws"

cleanup() {
    for h in $HANDLERS; do
        $CLICKHOUSE_CLIENT -q "DROP HANDLER IF EXISTS \`h_${h}_${DB}\`"
    done
}
trap cleanup EXIT
cleanup

# $1: label, $2: the expected hint, the rest: curl arguments.
check() {
    local label="$1" hint="$2"
    shift 2
    local out
    out=$(${CLICKHOUSE_CURL} -sS "$@" 2>&1)
    if grep -qF -- "$hint" <<< "$out"; then echo "$label: yes"; else echo "$label: no"; fi
}

$CLICKHOUSE_CLIENT -q "CREATE HANDLER \`h_exact_${DB}\` URL '/${DB}-arxiv-clickhouse' AS SELECT 1 FORMAT TSV"
$CLICKHOUSE_CLIENT -q "CREATE HANDLER \`h_prefix_${DB}\` URL PREFIX '/${DB}-api' AS SELECT 1 FORMAT TSV"
$CLICKHOUSE_CLIENT -q "CREATE HANDLER \`h_regexp_${DB}\` URL REGEXP '/${DB}-re.*' AS SELECT 1 FORMAT TSV"
$CLICKHOUSE_CLIENT -q "CREATE HANDLER \`h_proto_${DB}\` PROTOCOL some_other_protocol URL '/${DB}-proto' AS SELECT 1 FORMAT TSV"
$CLICKHOUSE_CLIENT -q "CREATE HANDLER \`h_post_${DB}\` URL '/${DB}-post' METHODS (POST) AS SELECT 1 FORMAT TSV"
$CLICKHOUSE_CLIENT -q "CREATE HANDLER \`h_two_${DB}\` URL '/${DB}-two/write' AS SELECT 1 FORMAT TSV"
$CLICKHOUSE_CLIENT -q "CREATE HANDLER \`h_svc_${DB}\` URL '/${DB}-svc/v1/write' AS SELECT 1 FORMAT TSV"

check "exact URL, unknown table" "Maybe you meant /${DB}-arxiv-clickhouse?" "${BASE}/${DB}_arxiv_clickhouse"
# An unsupported authorization scheme skips the path-as-table routing, so the request gets the plain 404.
check "exact URL, 404" "Maybe you meant /${DB}-arxiv-clickhouse." -H 'Authorization: XUnknownScheme abc' "${BASE}/${DB}_arxiv_clickhouse"
check "URL PREFIX" "Maybe you meant /${DB}-api?" "${BASE}/${DB}_api"
check "URL REGEXP" "Maybe you meant /${DB}-re" "${BASE}/${DB}_re"
check "other protocol" "Maybe you meant /${DB}-proto?" "${BASE}/${DB}_proto"
check "the requested path itself" "Maybe you meant /${DB}-post?" "${BASE}/${DB}-post"
check "method-restricted, typo" "Maybe you meant /${DB}-post?" "${BASE}/${DB}_post"
check "two segments, unknown database" "Or maybe HTTP handler /${DB}-two/write?" "${BASE}/${DB}-two/wirte"
check "three segments" "Or maybe HTTP handler /${DB}-svc/v1/write?" "${BASE}/${DB}-svc/v1/wirte"

$CLICKHOUSE_CLIENT -q "CREATE HANDLER \`h_self_${DB}\` URL '/${DB}-selfhintcomponent/x' METHODS (POST) AS SELECT 1 FORMAT TSV"
check "the requested path itself, two segments" "HTTP handler /${DB}-selfhintcomponent/x?" "${BASE}/${DB}-selfhintcomponent/x"
$CLICKHOUSE_CLIENT -q "CREATE HANDLER \`h_cmp_${DB}\` URL '/${DB}-cmp' AS SELECT 1 FORMAT TSV"
check "component equal to a handler" "Or maybe HTTP handler /${DB}-cmp?" "${BASE}/${DB}-cmp/zzzzzzzzzzzz"
check "decoded component" "Maybe you meant /dashboard?" "${BASE}/${DB}/dash%3Fboard"
$CLICKHOUSE_CLIENT -q "CREATE HANDLER \`h_pfx_${DB}\` URL '/${DB}-pfx-target' AS SELECT 1 FORMAT TSV"
# The `/api/v1` rule of tests/config/config.d/http_url_prefix.xml strips its prefix and reads the rest as a table.
check "url_prefix rule" "There is no handle /${DB}-pfx-targex. Maybe you meant /${DB}-pfx-target?" "${BASE}/api/v1/${DB}-pfx-targex"
$CLICKHOUSE_CLIENT -q "CREATE HANDLER \`h_p3_${DB}\` URL '/${DB}-p3/v1/abcdefgh' AS SELECT 1 FORMAT TSV"
$CLICKHOUSE_CLIENT -q "CREATE HANDLER \`h_p2_${DB}\` URL '/${DB}-p2/abcdefghij' AS SELECT 1 FORMAT TSV"
# Far from the whole path by the prefix, close to the path after it.
check "url_prefix rule, three segments" "Or maybe HTTP handler /${DB}-p3/v1/abcdefgh?" "${BASE}/api/v1/${DB}-p3/v1/zyxwvuts"
check "url_prefix rule, two segments" "Or maybe HTTP handler /${DB}-p2/abcdefghij?" "${BASE}/api/v1/${DB}-p2/zyxwvutsij"
$CLICKHOUSE_CLIENT -q "CREATE HANDLER \`h_qs_${DB}\` URL '/${DB}-qs?token=abc' AS SELECT 1 FORMAT TSV"
# A URL with a query string is never routed to, so the pre-auth 404 does not show it.
check "URL with a query string" "/${DB}-qs?token=abc" -H 'Authorization: XUnknownScheme abc' "${BASE}/${DB}-qs_token=abc"
$CLICKHOUSE_CLIENT -q "CREATE HANDLER \`h_ws_${DB}\` URL '/${DB}-ws token' AS SELECT 1 FORMAT TSV"
# A request target ends at whitespace, so a URL with a space is never routed to either.
check "URL with a space" "/${DB}-ws token" -H 'Authorization: XUnknownScheme abc' "${BASE}/${DB}-ws_token"

$CLICKHOUSE_CLIENT -q "DROP HANDLER \`h_exact_${DB}\`"
check "dropped handler" "Maybe you meant /${DB}-arxiv-clickhouse?" "${BASE}/${DB}_arxiv_clickhouse"
