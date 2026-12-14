#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The pages, scripts and styles of the Web UI, the SQL Console and ClickStack are embedded into the binary
# compressed with zstd. A client that accepts zstd gets the embedded bytes as they are,
# and for any other client the server decompresses them.

BASE_URL="${CLICKHOUSE_PORT_HTTP_PROTO}://${CLICKHOUSE_HOST}:${CLICKHOUSE_PORT_HTTP}"

function get()
{
    ${CLICKHOUSE_CURL} -sS "$@"
}

# 8 MiB is the largest window of a zstd frame that the browsers accept.
function unzstd()
{
    zstd -d -c --memory=8MB
}

function check()
{
    local path="$1"
    local url="${BASE_URL}${path}"

    local identity zstd gzip chrome
    identity=$(get "${url}" | md5sum)
    zstd=$(get -H 'Accept-Encoding: zstd' "${url}" | unzstd | md5sum)
    gzip=$(get -H 'Accept-Encoding: gzip' "${url}" | gzip -d | md5sum)
    # This is what Chrome sends.
    chrome=$(get -H 'Accept-Encoding: gzip, deflate, br, zstd' "${url}" | unzstd | md5sum)

    echo "${path}"
    [ "${identity}" != "$(md5sum < /dev/null)" ] && echo "  not empty" || echo "  empty"
    [ "${zstd}" == "${identity}" ] && echo "  zstd: the same content" || echo "  zstd: ${zstd} instead of ${identity}"
    [ "${gzip}" == "${identity}" ] && echo "  gzip: the same content" || echo "  gzip: ${gzip} instead of ${identity}"
    [ "${chrome}" == "${identity}" ] && echo "  zstd is preferred: the same content" || echo "  zstd is preferred: ${chrome} instead of ${identity}"

    # The headers.
    echo "  without Accept-Encoding: $(get -I "${url}" | grep -i -c '^Content-Encoding:')"
    get -I -H 'Accept-Encoding: zstd' "${url}" | grep -i -E '^(Content-Encoding|Vary):' | tr -d '\r' | sort | sed 's/^/  /'
    get -I -H 'Accept-Encoding: gzip' "${url}" | grep -i '^Content-Encoding:' | tr -d '\r' | sed 's/^/  /'
}

check "/play"
# A page that the server modifies before sending: the links to the scripts on a CDN are replaced with the embedded ones.
check "/dashboard"
check "/js/viz-standalone.js"
check "/ui"
check "/clickstack"

# The largest script of the SQL Console is larger than 8 MiB.
# The name of its file has a hash of the content, so take it from the page.
script=$(get "${BASE_URL}/ui" | grep -o -E '/ui/assets/index-[A-Za-z0-9_-]+\.js' | head -n1)
[ -n "${script}" ] && check "${script}" | sed "s|${script}|/ui/assets/index-HASH.js|"

# The embedded bytes are sent as they are. They are compressed with a high level at build time, so the response is
# noticeably smaller than the same content compressed with the level 1, which the server uses to compress a response on the fly.
on_the_fly=$(get "${BASE_URL}/play" | zstd -1 -c | wc -c)
embedded=$(get -H 'Accept-Encoding: zstd' "${BASE_URL}/play" | wc -c)
echo "at least 10% smaller than with the compression on the fly: $(( embedded > 0 && embedded * 10 < on_the_fly * 9 ))"
