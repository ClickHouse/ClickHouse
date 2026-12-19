#!/usr/bin/env bash
# DROP FUNCTION of a driver-created executable UDF.
# Expected behaviour (docs/reference/functions/regular-functions/udf.mdx, "Dropping a function"):
#   "DROP FUNCTION invokes the driver's drop_command (if present), removes the generated dynamic
#    configuration and the per-function working directory, reloads the executable UDF loader, and
#    removes the persisted query."
# and ("Persistence and restart"): the originating query is persisted as `ATTACH FUNCTION ...` under
# `user_defined_path`, and the generated configuration plus its `.workdir` sidecar under
# `dynamic_user_defined_executable_functions_path` are loaded directly on start, without re-running
# the driver. The test starts from exactly that persisted state, for two functions:
#   * `f_full_drv`, complete: its driver is declared, its `.workdir` sidecar points at a working
#     directory that holds a file. The drop must invoke the driver's drop_command, remove the
#     working directory and the sidecar, and unload the function in the same process.
#   * `f_gone_drv`, whose driver is no longer declared (it was removed from the configuration after
#     the function was created) and which has no working directory. The drop must still succeed with
#     the absent drop_command skipped, and must remove the generated configuration.
# A generated configuration alone makes a function callable, with no persisted query at all, so a
# lookup in the process that dropped it is what shows that the loader was reloaded there.

set -u

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WORK_DIR=$(mktemp -d)
trap 'rm -rf "$WORK_DIR"' EXIT
mkdir -p "$WORK_DIR/data" "$WORK_DIR/objects" "$WORK_DIR/dynamic" "$WORK_DIR/scripts"

# The driver is declared only so that `cov_stub` is a registered driver with a drop_command; the
# create_command is never needed, because a function whose generated config and working directory are
# both present is not recreated on start. The drop_command records the `--name` it was called with,
# in an absolute path: its own working directory is removed right after it runs.
printf '#!/bin/sh\nexit 0\n' > "$WORK_DIR/create.sh"
printf '#!/bin/sh\necho "$2" >> %s/drop_ran.tsv\nexit 0\n' "$WORK_DIR" > "$WORK_DIR/drop.sh"
chmod +x "$WORK_DIR/create.sh" "$WORK_DIR/drop.sh"

cat > "$WORK_DIR/cov_stub_driver.xml" <<EOF
<clickhouse>
    <driver>
        <name>cov_stub</name>
        <create_command>${WORK_DIR}/create.sh</create_command>
        <drop_command>${WORK_DIR}/drop.sh</drop_command>
        <engine_arguments>
            <code_language/>
        </engine_arguments>
    </driver>
</clickhouse>
EOF

# `dynamic` deliberately has no trailing slash: the server has to append one itself.
cat > "$WORK_DIR/config.xml" <<EOF
<clickhouse>
    <path>${WORK_DIR}/data/</path>
    <user_defined_path>${WORK_DIR}/objects</user_defined_path>
    <user_scripts_path>${WORK_DIR}/scripts/</user_scripts_path>
    <dynamic_user_defined_executable_functions_path>${WORK_DIR}/dynamic</dynamic_user_defined_executable_functions_path>
    <allow_experimental_executable_udf_drivers>1</allow_experimental_executable_udf_drivers>
    <user_defined_executable_function_drivers_config>${WORK_DIR}/cov_stub_driver.xml</user_defined_executable_function_drivers_config>
</clickhouse>
EOF

# Persisted state of a driver-created function: `ATTACH FUNCTION` and the generated config (`cat` = identity).
seed() {
    printf "ATTACH FUNCTION %s ARGUMENTS (x UInt64) RETURNS UInt64 ENGINE = \`%s\`(\`code_language\` = 'c') AS 'return x;'" \
        "$1" "$2" > "$WORK_DIR/objects/function_$1.sql"
    cat > "$WORK_DIR/dynamic/$1.xml" <<EOF
<functions>
    <function>
        <type>executable</type>
        <name>$1</name>
        <return_type>UInt64</return_type>
        <argument><name>x</name><type>UInt64</type></argument>
        <format>TabSeparated</format>
        <command>cat</command>
        <execute_direct>0</execute_direct>
    </function>
</functions>
EOF
}

WDIR_NAME=11111111-2222-3333-4444-555555555555
seed f_gone_drv no_such_driver
seed f_full_drv cov_stub
mkdir -p "$WORK_DIR/dynamic/$WDIR_NAME"
echo 99 > "$WORK_DIR/dynamic/$WDIR_NAME/marker.tsv"
printf '%s' "$WDIR_NAME" > "$WORK_DIR/dynamic/f_full_drv.workdir"

# Print the query result, the name of its error code, or `ok` when it returns nothing.
run() {
    local out
    out=$($CLICKHOUSE_LOCAL --config-file="$WORK_DIR/config.xml" --query "$1" 2>&1 \
          | sed -E 's/^Code: [0-9]+\. .*\(([A-Z_0-9]+)\)$/\1/')
    if [ -n "$out" ]; then echo "$out"; else echo "ok"; fi
}

echo "-- both functions are loaded from their persisted configuration and callable"
run "SELECT f_gone_drv(42), f_full_drv(7)"
echo "-- the complete function's working directory holds the file its driver left there"
run "SELECT v FROM file('$WORK_DIR/dynamic/$WDIR_NAME/marker.tsv', TSV, 'v UInt64')"
echo "-- dropping it unloads it in the same process that loaded it"
run "DROP FUNCTION f_full_drv; SELECT f_full_drv(7)"
echo "-- the registered driver's drop_command ran once, with the name of the dropped function"
run "SELECT n FROM file('$WORK_DIR/drop_ran.tsv', TSV, 'n String')"
echo "-- its working directory and its working-directory metadata are gone"
run "SELECT v FROM file('$WORK_DIR/dynamic/$WDIR_NAME/marker.tsv', TSV, 'v UInt64')"
run "SELECT count() FROM file('$WORK_DIR/dynamic/f_full_drv.workdir', LineAsString)"
echo "-- and it stays unknown in a new process, while the other function is untouched"
run "SELECT f_full_drv(7)"
run "SELECT f_gone_drv(42)"
echo "-- the function whose driver is no longer declared is dropped and unloaded the same way"
run "DROP FUNCTION f_gone_drv; SELECT f_gone_drv(42)"
echo "-- its generated configuration is gone, and no drop_command was run for it"
run "SELECT count() FROM file('$WORK_DIR/dynamic/f_gone_drv.xml', LineAsString)"
run "SELECT count() FROM file('$WORK_DIR/drop_ran.tsv', TSV, 'n String')"
echo "-- a second DROP FUNCTION of it fails, DROP FUNCTION IF EXISTS is a no-op"
run "DROP FUNCTION f_gone_drv"
run "DROP FUNCTION IF EXISTS f_gone_drv"
