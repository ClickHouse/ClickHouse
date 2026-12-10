#!/bin/bash

set -eo pipefail
shopt -s nullglob

DO_CHOWN=1
if [[ "${CLICKHOUSE_RUN_AS_ROOT:=0}" = "1" || "${CLICKHOUSE_DO_NOT_CHOWN:-0}" = "1" ]]; then
    DO_CHOWN=0
fi

# support `docker run --user=xxx:xxxx`
if [[ "$(id -u)" = "0" ]]; then
    if [[ "$CLICKHOUSE_RUN_AS_ROOT" = 1 ]]; then
        USER=0
        GROUP=0
    else
        USER="${CLICKHOUSE_UID:-"$(id -u clickhouse)"}"
        GROUP="${CLICKHOUSE_GID:-"$(id -g clickhouse)"}"
    fi
else
    USER="$(id -u)"
    GROUP="$(id -g)"
    DO_CHOWN=0
fi

# set some vars
CLICKHOUSE_CONFIG="${CLICKHOUSE_CONFIG:-/etc/clickhouse-server/config.xml}"
CLICKHOUSE_CONFIG_NAME="$(basename "$CLICKHOUSE_CONFIG")"
DEFAULT_CLUSTER_XML="$(dirname "$CLICKHOUSE_CONFIG")/${CLICKHOUSE_CONFIG_NAME%.*}.d/docker-default-cluster.xml"

# get CH directories locations
DATA_DIR="$(clickhouse extract-from-config --config-file "$CLICKHOUSE_CONFIG" --key=path || true)"
TMP_DIR="$(clickhouse extract-from-config --config-file "$CLICKHOUSE_CONFIG" --key=tmp_path || true)"
USER_PATH="$(clickhouse extract-from-config --config-file "$CLICKHOUSE_CONFIG" --key=user_files_path || true)"
LOG_PATH="$(clickhouse extract-from-config --config-file "$CLICKHOUSE_CONFIG" --key=logger.log --try || true)"
LOG_DIR=""
if [ -n "$LOG_PATH" ]; then LOG_DIR="$(dirname "$LOG_PATH")"; fi
ERROR_LOG_PATH="$(clickhouse extract-from-config --config-file "$CLICKHOUSE_CONFIG" --key=logger.errorlog --try || true)"
ERROR_LOG_DIR=""
if [ -n "$ERROR_LOG_PATH" ]; then ERROR_LOG_DIR="$(dirname "$ERROR_LOG_PATH")"; fi
FORMAT_SCHEMA_PATH="$(clickhouse extract-from-config --config-file "$CLICKHOUSE_CONFIG" --key=format_schema_path || true)"

# There could be many disks declared in config
readarray -t DISKS_PATHS < <(clickhouse extract-from-config --config-file "$CLICKHOUSE_CONFIG" --key='storage_configuration.disks.*.path' || true)
readarray -t DISKS_METADATA_PATHS < <(clickhouse extract-from-config --config-file "$CLICKHOUSE_CONFIG" --key='storage_configuration.disks.*.metadata_path' || true)

# A `filesystem_caches` entry is not a `storage_configuration` disk, so the paths above do not cover
# it, and `FileCache::initialize` cannot create one under a directory the server does not own.
# Absolute entries only: those are used verbatim, while a relative one is resolved by the server
# against a prefix (`filesystem_caches_path`, or `<path>/caches` when unset) that this script cannot
# reconstruct, so preparing it as written would create a directory nothing opens.
readarray -t FILESYSTEM_CACHES_PATHS < <(clickhouse extract-from-config --config-file "$CLICKHOUSE_CONFIG" --key='filesystem_caches.*.path' | grep '^/' || true)

CLICKHOUSE_USER="${CLICKHOUSE_USER:-default}"
CLICKHOUSE_PASSWORD_FILE="${CLICKHOUSE_PASSWORD_FILE:-}"
if [[ -n "${CLICKHOUSE_PASSWORD_FILE}" && -f "${CLICKHOUSE_PASSWORD_FILE}" ]]; then
    CLICKHOUSE_PASSWORD="$(cat "${CLICKHOUSE_PASSWORD_FILE}")"
fi
CLICKHOUSE_PASSWORD="${CLICKHOUSE_PASSWORD:-}"
CLICKHOUSE_DB="${CLICKHOUSE_DB:-}"
CLICKHOUSE_ACCESS_MANAGEMENT="${CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT:-0}"
CLICKHOUSE_SKIP_USER_SETUP="${CLICKHOUSE_SKIP_USER_SETUP:-0}"

function create_directory_and_do_chown() {
    local dir=$1
    # check if variable not empty
    [ -z "$dir" ] && return
    # ensure directories exist
    if [ "$DO_CHOWN" = "1" ]; then
        mkdir=( mkdir )
    else
        # if DO_CHOWN=0 it means that the system does not map root user to "admin" permissions
        # it mainly happens on NFS mounts where root==nobody for security reasons
        # thus mkdir MUST run with user id/gid and not from nobody that has zero permissions
        mkdir=( clickhouse su "${USER}:${GROUP}" mkdir )
    fi
    if ! "${mkdir[@]}" -p "$dir"; then
        echo "Couldn't create necessary directory: $dir"
        exit 1
    fi

    if [ "$DO_CHOWN" = "1" ]; then
        # ensure proper directories permissions
        # but skip it for if directory already has proper premissions, cause recursive chown may be slow
        if [ "$(stat -c %u "$dir")" != "$USER" ] || [ "$(stat -c %g "$dir")" != "$GROUP" ]; then
            chown -R "$USER:$GROUP" "$dir"
        fi
    fi
}

function manage_clickhouse_directories() {
    for dir in "$ERROR_LOG_DIR" \
      "$LOG_DIR" \
      "$TMP_DIR" \
      "$USER_PATH" \
      "$FORMAT_SCHEMA_PATH" \
      "${DISKS_PATHS[@]}" \
      "${DISKS_METADATA_PATHS[@]}" \
      "${FILESYSTEM_CACHES_PATHS[@]}"
    do
        create_directory_and_do_chown "$dir"
    done
}

function config_has() {
    clickhouse extract-from-config --config-file "$CLICKHOUSE_CONFIG" --key="$1" > /dev/null 2>&1
}

# The stock `default` cluster connects to its replica as `default` without a password, which the user setup replaces.
# If its only replica is this server, give the cluster a random secret instead, unless it was configured otherwise.
function refresh_default_cluster() {
    local config_d conf_d arg include_from_file leaves expected host port tcp_port secret
    config_d="$(dirname "$DEFAULT_CLUSTER_XML")"
    conf_d="$(dirname "$CLICKHOUSE_CONFIG")/conf.d"

    rm -f "$DEFAULT_CLUSTER_XML" 2> /dev/null || true
    if [ -e "$DEFAULT_CLUSTER_XML" ]; then
        echo "$0: cannot remove $DEFAULT_CLUSTER_XML, leaving the 'default' cluster as is"
        return 0
    fi

    for arg in "$@"; do
        if [[ "$arg" =~ ^-+config-file || "$arg" =~ ^-C || "$arg" =~ ^-+tcp_port([.=]|$) ]]; then
            echo "$0: the server arguments choose the configuration file or tcp_port, leaving the 'default' cluster as is"
            return 0
        fi
    done

    # The server resolves `from_zk` only with ZooKeeper, and this script cannot.
    if config_has zookeeper || config_has keeper || config_has keeper_server.raft_configuration; then
        include_from_file="$(clickhouse extract-from-config --config-file "$CLICKHOUSE_CONFIG" --key=include_from --try || true)"
        if grep -qsE 'from_zk|<include[[:space:]/>]' -- "$CLICKHOUSE_CONFIG" "$config_d"/* "$conf_d"/* ${include_from_file:+"$include_from_file"}; then
            echo "$0: the configuration takes elements from ZooKeeper, leaving the 'default' cluster as is"
            return 0
        fi
    fi

    # Only the stock shape: the leaves of the cluster are the replica's `host` and its `port`, if set. The server takes
    # every element starting with `shard`/`node` as a shard and every one starting with `replica` as a replica.
    leaves="$(clickhouse extract-from-config --config-file "$CLICKHOUSE_CONFIG" --key='remote_servers.default.*' 2> /dev/null | wc -l || true)"
    expected=1
    if config_has remote_servers.default.shard.replica.port; then expected=2; fi
    if [ "$((leaves))" != "$expected" ]; then
        return 0
    fi

    host="$(clickhouse extract-from-config --config-file "$CLICKHOUSE_CONFIG" --key=remote_servers.default.shard.replica.host --try || true)"
    port="$(clickhouse extract-from-config --config-file "$CLICKHOUSE_CONFIG" --key=remote_servers.default.shard.replica.port --try || true)"
    tcp_port="$(clickhouse extract-from-config --config-file "$CLICKHOUSE_CONFIG" --key=tcp_port --try || true)"
    port="${port:-$tcp_port}"
    case "$host" in
        localhost | 127.0.0.1 | ::1) ;;
        *) return 0 ;;
    esac
    if [ -z "$port" ] || [ "$port" != "$tcp_port" ]; then
        return 0
    fi

    if ! mkdir -p "$config_d" 2> /dev/null || [ ! -w "$config_d" ]; then
        echo "$0: cannot write $config_d, leaving the 'default' cluster as is"
        return 0
    fi

    secret="$(od -An -N32 -tx1 /dev/urandom 2> /dev/null | tr -d ' \n' || true)"
    if [ "${#secret}" != 64 ]; then
        echo "$0: cannot generate a secret, leaving the 'default' cluster as is"
        return 0
    fi

    echo "$0: generate a secret for the 'default' cluster"
    if ! cat <<EOT 2> /dev/null > "$DEFAULT_CLUSTER_XML"
<clickhouse>
  <remote_servers>
    <default>
      <secret>${secret}</secret>
    </default>
  </remote_servers>
</clickhouse>
EOT
    then
        echo "$0: cannot write $DEFAULT_CLUSTER_XML, leaving the 'default' cluster as is"
        rm -f "$DEFAULT_CLUSTER_XML" 2> /dev/null || true
    fi
}

function manage_clickhouse_user() {
    # Check if the `default` user is changed through any mounted file. It will mean that user took care of it already
    # First, extract the users_xml.path and check it's relative or absolute
    local USERS_XML USERS_CONFIG
    USERS_XML=$(clickhouse extract-from-config --config-file "$CLICKHOUSE_CONFIG" --key='user_directories.users_xml.path')
    case $USERS_XML in
        /* ) # absolute path
            cp "$USERS_XML" /tmp
            USERS_CONFIG="/tmp/$(basename "$USERS_XML")"
            ;;
        * ) # relative path to the $CLICKHOUSE_CONFIG
            cp "$(dirname "$CLICKHOUSE_CONFIG")/${USERS_XML}" /tmp
            USERS_CONFIG="/tmp/$(basename "$USERS_XML")"
            ;;
    esac

    # Compare original `users.default` to the processed one
    local ORIGINAL_DEFAULT PROCESSED_DEFAULT CLICKHOUSE_DEFAULT_CHANGED
    ORIGINAL_DEFAULT=$(clickhouse extract-from-config --config-file "$USERS_CONFIG" --key='users.default' | sha256sum)
    PROCESSED_DEFAULT=$(clickhouse extract-from-config --config-file "$CLICKHOUSE_CONFIG" --users --key='users.default' --try | sha256sum)
    [ "$ORIGINAL_DEFAULT" == "$PROCESSED_DEFAULT" ] && CLICKHOUSE_DEFAULT_CHANGED=0 || CLICKHOUSE_DEFAULT_CHANGED=1

    if [ "$CLICKHOUSE_SKIP_USER_SETUP" == "1" ]; then
        echo "$0: explicitly skip changing user 'default'"
        if [ -e "$DEFAULT_CLUSTER_XML" ]; then refresh_default_cluster "$@"; fi
    elif [ -n "$CLICKHOUSE_USER" ] && [ "$CLICKHOUSE_USER" != "default" ] || [ -n "$CLICKHOUSE_PASSWORD" ] || [ "$CLICKHOUSE_ACCESS_MANAGEMENT" != "0" ]; then
        # if clickhouse user is defined - create it (user "default" already exists out of box)
        echo "$0: create new user '$CLICKHOUSE_USER' instead 'default'"
        cat <<EOT > /etc/clickhouse-server/users.d/default-user.xml
<clickhouse>
  <!-- Docs: <https://clickhouse.com/docs/operations/settings/settings_users/> -->
  <users>
    <!-- Remove default user -->
    <default remove="remove">
    </default>

    <${CLICKHOUSE_USER}>
      <profile>default</profile>
      <networks>
        <ip>::/0</ip>
      </networks>
      <password><![CDATA[${CLICKHOUSE_PASSWORD//]]>/]]]]><![CDATA[>}]]></password>
      <quota>default</quota>
      <access_management>${CLICKHOUSE_ACCESS_MANAGEMENT}</access_management>
    </${CLICKHOUSE_USER}>
  </users>
</clickhouse>
EOT
        if [ "$CLICKHOUSE_USER" != "default" ] || [ -n "$CLICKHOUSE_PASSWORD" ]; then
            refresh_default_cluster "$@"
        else
            rm -f "$DEFAULT_CLUSTER_XML" 2> /dev/null || true
        fi
    elif [ "$CLICKHOUSE_DEFAULT_CHANGED" == "1" ]; then
        # Leave users as is
        if [ -e "$DEFAULT_CLUSTER_XML" ]; then refresh_default_cluster "$@"; fi
    else
        echo "$0: neither CLICKHOUSE_USER nor CLICKHOUSE_PASSWORD is set, disabling network access for user '$CLICKHOUSE_USER'"
        cat <<EOT > /etc/clickhouse-server/users.d/default-user.xml
<clickhouse>
  <!-- Docs: <https://clickhouse.com/docs/operations/settings/settings_users/> -->
  <users>
    <default>
      <!-- User default is available only locally -->
      <networks>
        <ip>::1</ip>
        <ip>127.0.0.1</ip>
      </networks>
    </default>
  </users>
</clickhouse>
EOT
        rm -f "$DEFAULT_CLUSTER_XML" 2> /dev/null || true
    fi
}

CLICKHOUSE_ALWAYS_RUN_INITDB_SCRIPTS="${CLICKHOUSE_ALWAYS_RUN_INITDB_SCRIPTS:-}"

function init_clickhouse_db() {
    # checking $DATA_DIR for initialization
    if [ -d "${DATA_DIR%/}/data" ]; then
        DATABASE_ALREADY_EXISTS='true'
    fi

    # run initialization if flag CLICKHOUSE_ALWAYS_RUN_INITDB_SCRIPTS is not empty or data directory is empty
    if [[ -n "${CLICKHOUSE_ALWAYS_RUN_INITDB_SCRIPTS}" || -z "${DATABASE_ALREADY_EXISTS}" ]]; then
      RUN_INITDB_SCRIPTS='true'
    fi

    if [ -n "${RUN_INITDB_SCRIPTS}" ]; then
        if [ -n "$(ls /docker-entrypoint-initdb.d/)" ] || [ -n "$CLICKHOUSE_DB" ]; then
            # port is needed to check if clickhouse-server is ready for connections
            HTTP_PORT="$(clickhouse extract-from-config --config-file "$CLICKHOUSE_CONFIG" --key=http_port --try)"
            HTTPS_PORT="$(clickhouse extract-from-config --config-file "$CLICKHOUSE_CONFIG" --key=https_port --try)"
            NATIVE_PORT="$(clickhouse extract-from-config --config-file "$CLICKHOUSE_CONFIG" --key=tcp_port --try)"

            if [ -n "$HTTP_PORT" ]; then
                URL="http://127.0.0.1:$HTTP_PORT/ping"
            else
                URL="https://127.0.0.1:$HTTPS_PORT/ping"
            fi

            # Listen only on localhost until the initialization is done
            clickhouse su "${USER}:${GROUP}" clickhouse-server --config-file="$CLICKHOUSE_CONFIG" -- --listen_host=127.0.0.1 &
            pid="$!"

            # check if clickhouse is ready to accept connections
            # will try to send ping clickhouse via http_port (max 1000 retries by default, with 1 sec timeout and 1 sec delay between retries)
            tries=${CLICKHOUSE_INIT_TIMEOUT:-1000}
            while ! wget --spider --no-check-certificate -T 1 -q "$URL" 2>/dev/null; do
                if [ "$tries" -le "0" ]; then
                    echo >&2 'ClickHouse init process timeout.'
                    exit 1
                fi
                tries=$(( tries-1 ))
                sleep 1
            done

            clickhouseclient=( clickhouse-client --multiquery --host "127.0.0.1" --port "$NATIVE_PORT" -u "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" )

            echo

            # create default database, if defined
            if [ -n "$CLICKHOUSE_DB" ]; then
                echo "$0: create database '$CLICKHOUSE_DB'"
                "${clickhouseclient[@]}" -q "CREATE DATABASE IF NOT EXISTS $CLICKHOUSE_DB";
            fi

            for f in /docker-entrypoint-initdb.d/*; do
                case "$f" in
                    *.sh)
                        if [ -x "$f" ]; then
                            echo "$0: running $f"
                            "$f"
                        else
                            echo "$0: sourcing $f"
                            # shellcheck source=/dev/null
                            . "$f"
                        fi
                        ;;
                    *.sql)    echo "$0: running $f"; "${clickhouseclient[@]}" < "$f" ; echo ;;
                    *.sql.gz) echo "$0: running $f"; gunzip -c "$f" | "${clickhouseclient[@]}"; echo ;;
                    *)        echo "$0: ignoring $f" ;;
                esac
                echo
            done

            if ! kill -s TERM "$pid" || ! wait "$pid"; then
                echo >&2 'Finishing of ClickHouse init process failed.'
                exit 1
            fi
        fi
    else
        echo "ClickHouse Database directory appears to contain a database; Skipping initialization"
    fi
}

# The server adjusts some of its resource limits by itself, but it runs as an unprivileged user, which can only raise
# a soft limit up to the hard one. Raising a hard limit requires the `SYS_RESOURCE` capability (e.g. `docker run
# --cap-add=SYS_RESOURCE`), and the server does not have it after the switch of the user, even if the container does.
# The limits are inherited, so they are raised here, as far as this process is permitted to: without the capability
# the hard limits stay as they are.
function raise_resource_limits() {
    # Pending signals (`ulimit -i`). The query profiler keeps a couple of timers for every thread of the server, and
    # every timer takes a slot in the queue of pending signals of the user, which is shared by all the processes of
    # the user on the host, including the ones in other containers. When the queue is full, the server cannot create
    # the timers: it logs `CANNOT_CREATE_TIMER` and does not profile the affected threads. The server raises this
    # limit only if `pending_signals` is configured, so the soft limit is raised here as well.
    if ! ulimit -i unlimited 2> /dev/null; then
        local soft hard
        soft="$(ulimit -S -i)"
        hard="$(ulimit -H -i)"
        if [ "$soft" != "$hard" ]; then
            # The profiler is optional: the server starts even if a sandbox does not let it change the limit.
            ulimit -S -i "$hard" || true
        fi
    fi

    # Threads (`ulimit -u`), counted for the user on the whole host as well. The server raises the soft limit up to
    # the hard one and warns if it is lower than 30000.
    ulimit -u unlimited 2> /dev/null || true

    # The size of a core dump (`ulimit -c`). The server sets the soft limit to `core_dump.size_limit`, so only the
    # hard one is lifted.
    ulimit -H -c unlimited 2> /dev/null || true

    # Open files (`ulimit -n`). The server raises the soft limit to `max_open_files`, or up to the hard limit if it
    # is not set. So the hard limit is lifted only if `max_open_files` is set, in the configuration file or in the
    # arguments of the server, and it is lifted up to the system maximum: the value is for the server to parse
    # (e.g. `100K`). Without `max_open_files` the server would raise its soft limit up to that maximum as well, and
    # the maximum can be two billion.
    #
    # The server takes a property from an argument with any number of leading dashes, as `--key=value` or
    # `--key value`, and the last one wins. This way the arguments can also choose another configuration file
    # (`-- --config-file=/etc/clickhouse-server/custom.xml`), and then it is the one to look into.
    local config_file="$CLICKHOUSE_CONFIG" max_open_files="" arg previous=""
    for arg in "$@"; do
        if [[ "$arg" =~ ^-+config-file=(.*)$ ]]; then
            config_file="${BASH_REMATCH[1]}"
        elif [[ "$previous" =~ ^-+config-file$ && "$arg" != -* && "$arg" != *=* ]]; then
            config_file="$arg"
        elif [[ "$arg" =~ ^-+max_open_files(=|$) ]]; then
            max_open_files="$arg"
        fi
        previous="$arg"
    done
    if [ -z "$max_open_files" ]; then
        max_open_files="$(clickhouse extract-from-config --config-file "$config_file" --key=max_open_files --try || true)"
    fi
    if [ -n "$max_open_files" ] && [ -r /proc/sys/fs/nr_open ]; then
        ulimit -H -n "$(< /proc/sys/fs/nr_open)" 2> /dev/null || true
    fi
}

# if no args passed to `docker run` or first argument start with `--`, then the user is passing clickhouse-server arguments
if [[ $# -lt 1 ]] || [[ "$1" == "--"* ]]; then
    # Watchdog is launched by default, but does not send SIGINT to the main process,
    # so the container can't be finished by ctrl+c
    CLICKHOUSE_WATCHDOG_ENABLE=${CLICKHOUSE_WATCHDOG_ENABLE:-0}
    export CLICKHOUSE_WATCHDOG_ENABLE

    # First of all: everything started below inherits the limits, including the temporary server of the initialization.
    raise_resource_limits "$@"

    create_directory_and_do_chown "$DATA_DIR"

    # Change working directory to $DATA_DIR in case there're paths relative to $DATA_DIR, also avoids running
    # clickhouse-server at root directory.
    cd "$DATA_DIR"

    # Using functions here to avoid unnecessary work in case of launching other binaries,
    # inspired by postgres, mariadb etc. entrypoints
    # It is necessary to pass the docker library consistency test
    manage_clickhouse_directories
    manage_clickhouse_user "$@"
    init_clickhouse_db

    # This replaces the shell script with the server:
    exec clickhouse su "${USER}:${GROUP}" clickhouse-server --config-file="$CLICKHOUSE_CONFIG" "$@"
fi

# Otherwise, we assume the user want to run his own process, for example a `bash` shell to explore this image
exec "$@"

# vi: ts=4: sw=4: sts=4: expandtab
