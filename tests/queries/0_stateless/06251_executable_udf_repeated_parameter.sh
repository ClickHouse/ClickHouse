#!/usr/bin/env bash
# A parameter of an executable user defined function that is repeated in <command> after
# another parameter is the same parameter: `{p:UInt64} {q:UInt64} {p:UInt64}` declares two
# parameters, `p` and `q`, and the value of `p` goes into both places of `p`. A repeat of
# `p` with another type is refused with TYPE_MISMATCH.
# https://github.com/ClickHouse/ClickHouse/issues/141893
# The functions are defined through clickhouse-local server arguments rather than in the
# server test configuration, so a server without the fix fails this test only, instead of
# failing at startup while loading the configuration.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR=${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_udf
rm -rf "$DIR"
SCRIPTS=$DIR/scripts
mkdir -p "$SCRIPTS"

# Prints its own arguments, i.e. the argument vector the server built from <command>.
cat > "$SCRIPTS"/args.sh <<'EOS'
#!/usr/bin/env bash
while read -r line; do echo "[$*]"; done
EOS
chmod 0755 "$SCRIPTS"/args.sh

cat > "$DIR"/function.xml <<'EOS'
<functions>
    <function>
        <type>executable</type><name>rp_repeated</name><format>TabSeparated</format>
        <argument><type>UInt64</type></argument><return_type>String</return_type>
        <command>args.sh {p:UInt64} {q:UInt64} {p:UInt64}</command>
    </function>
    <function>
        <type>executable</type><name>rp_mismatch</name><format>TabSeparated</format>
        <argument><type>UInt64</type></argument><return_type>String</return_type>
        <command>args.sh {p:UInt64} {q:UInt64} {p:String}</command>
    </function>
</functions>
EOS

# --ignore-error keeps the remaining statements running after a failing one.
$CLICKHOUSE_LOCAL --ignore-error --output-format TSV -q "
    SELECT 'two', rp_repeated(1, 2)(0);
    SELECT 'three', rp_repeated(1, 2, 3)(0);
    SELECT 'one', rp_repeated(1)(0);
    SELECT 'registered', groupArray(name) FROM (SELECT name FROM system.functions WHERE startsWith(name, 'rp_') ORDER BY name);
    SYSTEM RELOAD FUNCTIONS;
    " -- \
    --user_scripts_path="$SCRIPTS" \
    --user_defined_executable_functions_config="$DIR"/function.xml \
    > "$DIR"/out 2> "$DIR"/err

cat "$DIR"/out
# Only the error code names are kept, sorted and deduplicated.
grep -oa -E '\((BAD_ARGUMENTS|TYPE_MISMATCH)\)' "$DIR"/err | sort -u

rm -rf "$DIR"
