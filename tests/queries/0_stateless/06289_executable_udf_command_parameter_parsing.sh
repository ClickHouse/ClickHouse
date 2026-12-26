#!/usr/bin/env bash
# An executable user defined function can declare constant parameters as `{name:Type}`
# fragments inside <command>. The loader keeps the name, drops the type and leaves
# `{name}` behind, and the call `f(<parameters>)(<arguments>)` puts the parameter values
# into those places. A fragment that is not a complete `{name:Type}` is no parameter: it
# stays in the command line as it is written.
# Expected behaviour: docs/reference/functions/regular-functions/udf.mdx, section
# "Use parameters in `command` setting" (#udf-parameters-in-command).
# A repeated parameter name is only recognised as the same parameter while the list of
# parameters is not relocated, so with several distinct names a repetition can be counted
# as a new parameter: https://github.com/ClickHouse/ClickHouse/issues/141893 . This test
# therefore uses at most one distinct name per command and asserts nothing of that case.
# Parameters need `execute_direct`, which is on by default, so the command line is built
# without a shell. `args.sh` prints its own arguments, so every value printed below is the
# argument vector the server built from <command>.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR=${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_udf
rm -rf "$DIR"
SCRIPTS=$DIR/scripts
mkdir -p "$SCRIPTS"

cat > "$SCRIPTS"/args.sh <<'EOS'
#!/usr/bin/env bash
while read -r line; do echo "[$*]"; done
EOS
chmod 0755 "$SCRIPTS"/args.sh

cat > "$DIR"/function.xml <<'EOS'
<functions>
    <function>
        <type>executable</type><name>cg_plain</name><format>TabSeparated</format>
        <argument><type>UInt64</type></argument><return_type>String</return_type>
        <command>args.sh {p:UInt64}</command>
    </function>
    <function>
        <type>executable</type><name>cg_unclosed</name><format>TabSeparated</format>
        <argument><type>UInt64</type></argument><return_type>String</return_type>
        <command>args.sh {p:UInt64</command>
    </function>
    <function>
        <type>executable</type><name>cg_late_colon</name><format>TabSeparated</format>
        <argument><type>UInt64</type></argument><return_type>String</return_type>
        <command>args.sh {p} {q:UInt64}</command>
    </function>
    <function>
        <type>executable</type><name>cg_empty_type</name><format>TabSeparated</format>
        <argument><type>UInt64</type></argument><return_type>String</return_type>
        <command>args.sh {p:}</command>
    </function>
    <function>
        <type>executable</type><name>cg_same_twice</name><format>TabSeparated</format>
        <argument><type>UInt64</type></argument><return_type>String</return_type>
        <command>args.sh {p:UInt64} {p:UInt64}</command>
    </function>
    <function>
        <type>executable</type><name>cg_two_types</name><format>TabSeparated</format>
        <argument><type>UInt64</type></argument><return_type>String</return_type>
        <command>args.sh {p:UInt64} {p:String}</command>
    </function>
</functions>
EOS

# UDF definitions are server configuration, so they are injected as clickhouse-local server
# arguments, as in 02833_local_udf_options.sh. --ignore-error keeps the remaining statements
# running after a failing one, so one invocation covers every case:
#   plain       one `{p:UInt64}`, the documented form: the parameter value replaces it
#   cg_plain without its parameter must raise BAD_ARGUMENTS. When probing the arity of
#   a bare function name, the analyzer must catch that error so the column wins instead.
#   Passing that integer column to arrayMap then raises ILLEGAL_TYPE_OF_ARGUMENT.
#   unclosed    `{p:UInt64` has no closing brace, so it is no parameter at all and the
#               function takes none; the fragment stays one command line argument
#   late-colon  `{p}` carries no type and the next colon belongs to the following fragment,
#               so only `q` becomes a parameter and `{p}` stays as written
#   empty-type  `{p:}` names no type, so it is no parameter either
#   same-twice  one name twice with the same type is one parameter, and its one value is
#               put into both places
#   two-types   one name twice with two types is refused with TYPE_MISMATCH; the function
#               is then not registered, so calling it reports UNKNOWN_FUNCTION, and
#               SYSTEM RELOAD FUNCTIONS reports the refusal itself
# The last SELECT counts the functions of this configuration file that were registered: the
# five well formed ones, and not cg_two_types.
$CLICKHOUSE_LOCAL --ignore-error --output-format TSV -q "
    SELECT 'plain', cg_plain(5)(1);
    SELECT cg_plain(1);
    SELECT arrayMap(cg_plain, [1, 2, 3]) FROM (SELECT 1 AS cg_plain);
    SELECT 'unclosed', cg_unclosed(1);
    SELECT 'late-colon', cg_late_colon(7)(1);
    SELECT 'empty-type', cg_empty_type(1);
    SELECT 'same-twice', cg_same_twice(9)(1);
    SELECT 'two-types', cg_two_types(1)(1);
    SELECT 'registered', count() FROM system.functions WHERE startsWith(name, 'cg_');
    SYSTEM RELOAD FUNCTIONS;
    " -- \
    --user_scripts_path="$SCRIPTS" \
    --user_defined_executable_functions_config="$DIR"/function.xml \
    > "$DIR"/out 2> "$DIR"/err

cat "$DIR"/out
# Only the error code names are kept: the messages carry the function name and the type names.
# They are sorted and deduplicated, so a repeated report of the same refusal reads the same.
grep -oa -E '\((BAD_ARGUMENTS|ILLEGAL_TYPE_OF_ARGUMENT|UNKNOWN_FUNCTION|TYPE_MISMATCH)\)' "$DIR"/err | sort -u

rm -rf "$DIR"
