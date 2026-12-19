#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A `Remote`/`RemoteSecure` database takes either 2 to 4 positional arguments
# ('addresses_expr', 'database'[, 'user'[, 'password']]) or a named collection, in which the address
# is either `addresses_expr` or a `host` with an optional `port`. Expected behaviour source: the
# `common_description` documentation block of `registerDatabaseRemote` in
# src/Databases/DatabaseRemote.cpp, sections "Engine Parameters" and "Using named collections".
#
# `addresses_expr` is passed on as it is, while a `host` is bracketed when it is an IPv6 literal,
# because the address is later split at the first ':' outside the brackets to find the port. The
# same literal is therefore accepted as a host and rejected as an address expression.
#
# The arms run in `clickhouse-local`: a named collection belongs to the server that holds it, and in
# a private process its name cannot collide with the one a concurrent copy of this test creates.
# Nothing is connected: the addresses are from the documentation-only prefix of RFC 3849, and only
# the address expression itself is parsed while the database is created.

local_query()
{
    ${CLICKHOUSE_LOCAL} --query "$1" 2>&1 |
        grep -av "ASan doesn't fully support makecontext/swapcontext functions"
}

# Prints the label and the name of the error code the statements are rejected with.
expect_rejected()
{
    printf '%s\t' "$1"
    local_query "$2" | grep -aom1 'BAD_ARGUMENTS' || echo 'not rejected with BAD_ARGUMENTS'
}

# Both engines read their arguments the same way and differ only in the transport, so every arm runs
# for both of them.
for engine in Remote RemoteSecure
do
    echo "--- $engine"

    expect_rejected 'no arguments' "CREATE DATABASE d ENGINE = $engine"

    expect_rejected 'one argument' "CREATE DATABASE d ENGINE = $engine('[2001:db8::1]:9000')"

    expect_rejected 'five arguments' \
        "CREATE DATABASE d ENGINE = $engine('[2001:db8::1]:9000', 'system', 'u', 'p', 'extra')"

    # The collection is there (its name is printed), and what is rejected is the address in it: an
    # IPv6 literal has to be bracketed in `addresses_expr` by hand, or its first ':' reads as the
    # separator of the port.
    local_query "
        CREATE NAMED COLLECTION nc_unbracketed_address AS
            addresses_expr = '2001:db8::4:9000', database = 'system';
        SELECT name FROM system.named_collections WHERE name = 'nc_unbracketed_address';
        CREATE DATABASE d ENGINE = $engine(nc_unbracketed_address)" |
        grep -ao -e 'nc_unbracketed_address' -e 'BAD_ARGUMENTS'

    # A bracketed `addresses_expr`, a `host` with and without a `port`, and the same unbracketed
    # IPv6 literal as a `host`, which the engine brackets itself. Every form names the database it
    # created, with the engine that created it.
    local_query "
        CREATE NAMED COLLECTION nc_expr AS
            addresses_expr = '[2001:db8::1]:9000', database = 'system';
        CREATE NAMED COLLECTION nc_host_port AS
            host = '[2001:db8::2]', port = 9000, database = 'system';
        CREATE NAMED COLLECTION nc_host AS
            host = '[2001:db8::3]', database = 'system';
        CREATE NAMED COLLECTION nc_bare_host AS
            host = '2001:db8::4', port = 9000, database = 'system';
        CREATE DATABASE from_addresses_expr ENGINE = $engine(nc_expr);
        CREATE DATABASE from_host_and_port ENGINE = $engine(nc_host_port);
        CREATE DATABASE from_host_only ENGINE = $engine(nc_host);
        CREATE DATABASE from_unbracketed_host ENGINE = $engine(nc_bare_host);
        SELECT name, engine FROM system.databases WHERE engine LIKE 'Remote%' ORDER BY name"
done
