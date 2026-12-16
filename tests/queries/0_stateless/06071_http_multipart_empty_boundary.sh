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
# `ExternalTablesHandler` skips the unread data itself only under `http_max_multipart_form_data_size`, so a user turns the limit off (it cannot be set through URL parameters) to leave the skipping to `HTMLForm`.
# The unread data of `a` is a single character: scanning for the next boundary from inside the part reads it together with the line break and the boundary of `b` as one line, misses that boundary, and drops `b` from the form.
user="u_${CLICKHOUSE_DATABASE}"
${CLICKHOUSE_CLIENT} -q "CREATE USER $user IDENTIFIED WITH plaintext_password BY 'pw' SETTINGS http_max_multipart_form_data_size = 0"
${CLICKHOUSE_CLIENT} -q "GRANT CREATE TEMPORARY TABLE, SELECT ON *.* TO $user"
body=$'--x\r\nContent-Disposition: form-data; name="a"; filename="a"\r\n\r\n1\r\n--x\r\nContent-Disposition: form-data; name="b"; filename="b"\r\n\r\n1\n2\n3\n\r\n--x--\r\n'
${CLICKHOUSE_CURL} -sS -H 'Content-Type: multipart/form-data; boundary=x' --data-binary "${body}" \
    "${CLICKHOUSE_URL}&user=${user}&password=pw&query=SELECT+(SELECT+count()+FROM+a),+(SELECT+sum(x)+FROM+b)&a_format=One&a_structure=dummy+UInt8&b_structure=x+UInt64"
${CLICKHOUSE_CLIENT} -q "DROP USER $user"
