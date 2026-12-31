#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A `Nested` member that a child of a `Merge` table lacks takes its sizes only from a member that the user may select from the child.
# A `REVOKE` on `n.x` applies to `n.x.a`, but not to `n.b`.

user="user_05328_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} --query "
CREATE TABLE t (k UInt8, \`n.x.a\` Array(UInt8)) ENGINE = MergeTree ORDER BY k;
INSERT INTO t VALUES (1, [1, 2]);
CREATE TABLE m (k UInt8, \`n.b\` Array(Nullable(UInt8))) ENGINE = Merge(currentDatabase(), '^t\$');
DROP USER IF EXISTS ${user};
CREATE USER ${user} IDENTIFIED WITH plaintext_password BY 'password';
GRANT SELECT ON ${CLICKHOUSE_DATABASE}.* TO ${user};
REVOKE SELECT(\`n.x\`) ON ${CLICKHOUSE_DATABASE}.t FROM ${user};
"

${CLICKHOUSE_CLIENT} --user "${user}" --password password --query "SELECT k, n.b FROM m"
# The row policy reads the member, so it is in the stream.
${CLICKHOUSE_CLIENT} --query "CREATE ROW POLICY p_05328 ON ${CLICKHOUSE_DATABASE}.t USING NOT has(n.x.a, 9) TO ALL"
${CLICKHOUSE_CLIENT} --user "${user}" --password password --query "SELECT k, n.b FROM m"
${CLICKHOUSE_CLIENT} --query "DROP ROW POLICY p_05328 ON ${CLICKHOUSE_DATABASE}.t"
${CLICKHOUSE_CLIENT} --query "GRANT SELECT(\`n.x\`) ON ${CLICKHOUSE_DATABASE}.t TO ${user}"
${CLICKHOUSE_CLIENT} --user "${user}" --password password --query "SELECT k, n.b FROM m"

${CLICKHOUSE_CLIENT} --query "DROP USER ${user}; DROP TABLE m, t"
