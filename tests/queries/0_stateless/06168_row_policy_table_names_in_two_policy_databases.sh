#!/usr/bin/env bash
# Tags: shard, no-fasttest
# The second part of 06168_row_policy_table_names_in_policy_database: one read applies two row policies on tables of two
# databases (an Alias table and its target, or two tables of a Merge), and each policy reads the tables of its own database.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

D=${CLICKHOUSE_DATABASE}
A=${D}_a
O=${D}_other
V=${D}_vb
# Users and policies are server-global.
U="u_${D}"
P="rp_${D}"

FORMS="in jg sc mrg view views vb valias valiasq"

function cleanup()
{
    local policied="${D}.ms, ${A}.ms, ${D}.tgt_not, ${A}.al_not" tables="mrg, ms, tgt_not"
    for form in ${FORMS}; do
        policied+=", ${D}.tgt_${form}, ${A}.al_${form}"
        tables+=", tgt_${form}"
    done
    ${CLICKHOUSE_CLIENT} --multiquery --query "
    DROP ROW POLICY IF EXISTS ${P} ON ${policied};
    DROP USER IF EXISTS ${U};
    DROP DATABASE IF EXISTS ${A};
    DROP DATABASE IF EXISTS ${O};
    DROP DATABASE IF EXISTS ${V};
    DROP TABLE IF EXISTS ${tables}, allowed, allowed_join;
    "
}
trap cleanup EXIT

# The policies on the tables of ${D} allow the tenants 1 and 3, those on the tables of ${A} the tenants 1 and 2.
SETUP="
SET async_insert = 0;
CREATE TABLE allowed (tenant UInt8) ENGINE = Memory;
INSERT INTO allowed VALUES (1), (3);
CREATE TABLE allowed_join (tenant UInt8, ok UInt8) ENGINE = Join(ANY, LEFT, tenant);
INSERT INTO allowed_join VALUES (1, 1), (3, 1);
CREATE DATABASE ${A};
CREATE TABLE ${A}.allowed (tenant UInt8) ENGINE = Memory;
INSERT INTO ${A}.allowed VALUES (1), (2);
CREATE TABLE ${A}.allowed_join (tenant UInt8, ok UInt8) ENGINE = Join(ANY, LEFT, tenant);
INSERT INTO ${A}.allowed_join VALUES (1, 1), (2, 1);
CREATE DATABASE ${O};
CREATE TABLE ${O}.allowed (tenant UInt8) ENGINE = Memory;
INSERT INTO ${O}.allowed VALUES (3);
CREATE TABLE ${O}.allowed_join (tenant UInt8, ok UInt8) ENGINE = Join(ANY, LEFT, tenant);
INSERT INTO ${O}.allowed_join VALUES (3, 1);
-- CREATE VIEW does not qualify the name of a temporary table: the query of allowed_vb names a bare allowed.
-- Not in a Replicated database, whose replicas run the CREATE without the temporary table.
CREATE DATABASE ${V} ENGINE = Atomic;
CREATE TEMPORARY TABLE allowed (tenant UInt8);
CREATE VIEW ${V}.allowed_vb SQL SECURITY INVOKER AS SELECT tenant FROM allowed;
DROP TEMPORARY TABLE allowed;

CREATE USER ${U} NOT IDENTIFIED DEFAULT DATABASE ${O};
GRANT SELECT ON ${D}.*, SELECT ON ${A}.*, SELECT ON ${O}.*, SELECT ON ${V}.*, CREATE TEMPORARY TABLE ON *.* TO ${U};
"

for form in ${FORMS} not; do
    # A read through Merge computes an ALIAS column over a virtual column once, before the policies.
    ok=""
    [[ ${form} == valias ]] && ok=", ok UInt8 ALIAS if(_table = '', 0, joinGet('allowed_join', 'ok', tenant))"
    [[ ${form} == valiasq ]] && ok=", ok UInt8 ALIAS if(_table = '', 0, joinGet('${D}.allowed_join', 'ok', tenant))"
    SETUP+="
    CREATE TABLE tgt_${form} (tenant UInt8, secret String${ok}) ENGINE = MergeTree ORDER BY tenant;
    INSERT INTO tgt_${form} VALUES (1, 't1'), (2, 't2'), (3, 't3');
    CREATE TABLE ${A}.al_${form} ENGINE = Alias(${D}, tgt_${form});"
done
for database in "${D}" "${A}"; do
    SETUP+="
    CREATE TABLE ${database}.ms (tenant UInt8, secret String) ENGINE = MergeTree ORDER BY tenant;
    INSERT INTO ${database}.ms VALUES (1, 't1'), (2, 't2'), (3, 't3');"
done
SETUP+="
CREATE TABLE mrg ENGINE = Merge('${A}', '^al_in\$');
"

# Both policies of a pair have the same text: a node, a set or a scalar that the two shared would read one database.
function create_policies()
{
    local form=$1 condition=$2
    SETUP+="
    CREATE ROW POLICY ${P} ON ${D}.tgt_${form}, ${A}.al_${form} USING ${condition} TO ${U};"
}
create_policies in "tenant IN (SELECT tenant FROM allowed)"
create_policies jg "joinGet('allowed_join', 'ok', tenant) = 1"
create_policies sc "has((SELECT groupArray(tenant) FROM allowed), tenant)"
create_policies mrg "tenant IN (SELECT tenant FROM merge('^allowed\$'))"
create_policies view "tenant IN (SELECT tenant FROM view(SELECT tenant FROM allowed))"
create_policies views "has((SELECT groupArray(tenant) FROM view(SELECT tenant FROM allowed)), tenant)"
create_policies vb "tenant IN ${V}.allowed_vb"
create_policies valias "ok = 1"
create_policies valiasq "ok = 1 AND tenant IN allowed"
SETUP+="
CREATE ROW POLICY ${P} ON ${D}.ms, ${A}.ms USING has((SELECT groupArray(tenant) FROM allowed), tenant) TO ${U};
CREATE ROW POLICY ${P} ON ${D}.tgt_not USING tenant IN (SELECT tenant FROM allowed) TO ${U};
CREATE ROW POLICY ${P} ON ${A}.al_not USING tenant NOT IN (SELECT tenant FROM allowed) TO ${U};"
${CLICKHOUSE_CLIENT} --multiquery --query "${SETUP}"

# HTTP: with a client for each query the test is too slow for the flaky check under ASan.
function reader()
{
    ${CLICKHOUSE_CURL} -sS --form-string "query=$1" \
        "${CLICKHOUSE_PORT_HTTP_PROTO}://${CLICKHOUSE_HOST}:${CLICKHOUSE_PORT_HTTP}/?database=${O}&user=${U}" 2>&1 \
        | grep -oE '^t[0-9]$|^M4 .*$|NOT_IMPLEMENTED|Code: [0-9]+' | xargs
}

echo "-- M1: an Alias table and its target, directly and through Merge (t1)"
for form in ${FORMS}; do
    echo -n "M1 ${form}: "; reader "SELECT secret FROM ${A}.al_${form} ORDER BY secret"
    # Merge computes the column once, but its value differs in the two databases.
    note=""
    [[ ${form} == valias ]] && note=" (NOT_IMPLEMENTED)"
    echo -n "M1 ${form}, through merge()${note}: "; reader "SELECT secret FROM merge('${A}', '^al_${form}\$') ORDER BY secret"
done
# With the databases of the two policies swapped the tenant 2 would pass.
echo -n "M1 IN on the target, NOT IN on the alias (t3): "; reader "SELECT secret FROM ${A}.al_not ORDER BY secret"
echo -n "M1 IN on the target, NOT IN on the alias, through merge() (t3): "; reader "SELECT secret FROM merge('${A}', '^al_not\$') ORDER BY secret"
echo -n "M2 a Merge table over the Alias table: "; reader "SELECT secret FROM ${D}.mrg ORDER BY secret"
echo -n "M3 a view as a set, IN of the reader over the same view: "
reader "SELECT secret FROM ${A}.al_vb WHERE tenant NOT IN ${V}.allowed_vb ORDER BY secret"
echo "-- M4: a Merge over two tables of two databases (A: t1 t2, D: t1 t3)"
reader "SELECT 'M4 ' || if(_database = '${D}', 'D', 'A') || ': ' || arrayStringConcat(arraySort(groupArray(secret)), ' ')
    FROM merge(REGEXP('^${D}(_a)?\$'), '^ms\$') GROUP BY _database ORDER BY ALL"
