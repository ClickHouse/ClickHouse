#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh


# A `multipart/form-data` request must declare a non-empty boundary.
body=$'--x\r\nContent-Disposition: form-data; name="a"\r\n\r\n1\r\n--x--\r\n'
for content_type in 'multipart/form-data; boundary=' 'multipart/form-data; boundary=""' 'multipart/form-data'
do
    ${CLICKHOUSE_CURL} -sS -o /dev/null -w '%{http_code}\n' -H "Content-Type: ${content_type}" --data-binary "${body}" "${CLICKHOUSE_URL}&query=SELECT+1"
    ${CLICKHOUSE_CURL} -sS -H "Content-Type: ${content_type}" --data-binary "${body}" "${CLICKHOUSE_URL}&query=SELECT+1" | grep -o -m1 'Code: 36'
done

# The same body with its boundary declared is accepted.
${CLICKHOUSE_CURL} -sS -H 'Content-Type: multipart/form-data; boundary=x' --data-binary "${body}" "${CLICKHOUSE_URL}&query=SELECT+1"

# An external table whose format does not read its data (`One`) is followed by another part, which is still parsed.
data="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_data.tsv"
printf '1\n2\n3\n' > "${data}"
${CLICKHOUSE_CURL} -sS -F "a=@${data}" -F "b=@${data}" \
    "${CLICKHOUSE_URL}&query=SELECT+(SELECT+count()+FROM+a),+(SELECT+sum(x)+FROM+b)&a_format=One&a_structure=dummy+UInt8&b_structure=x+UInt64"
rm -f "${data}"
