#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `SYSTEM START/STOP LISTEN <group> EXCEPT <group>` in `clickhouse-local`.
#
# The grammar accepts an `EXCEPT` list only after a group (`QUERIES ALL`,
# `QUERIES DEFAULT`, `QUERIES CUSTOM`), and the entries of that list may be
# groups themselves, not only single protocols (`ParserSystemQuery.cpp`).
#
# Expected behaviour source: docs/concepts/features/tools-and-utilities/
# clickhouse-local.mdx, "Starting TCP and HTTP Listeners" - `clickhouse-local`
# opens only plain `TCP` and `HTTP` listeners. `validateLocalServerListenType`
# in `programs/local/LocalServer.cpp` therefore rejects a grouped request whose
# `EXCEPT` list strips both of them with `UNSUPPORTED_METHOD`, instead of
# silently doing nothing.
#
# `TCP` and `HTTP` are both members of the default query group, so:
#   - `EXCEPT QUERIES ALL`     removes both    -> rejected,
#   - `EXCEPT QUERIES DEFAULT` removes both    -> rejected,
#   - `EXCEPT QUERIES CUSTOM`  removes neither -> both listeners start.
# Existing tests only exclude the single protocols `TCP` / `HTTP`, so the
# group-excludes-group forms above are what this test pins down.

# Fail fast: every command below is an assertion, so a single unexpected
# non-zero exit (e.g. a rejection check that stops throwing) must fail the test.
set -e

# Both rejected forms: `QUERIES ALL` excluding itself, and `QUERIES ALL`
# excluding the default group that both managed protocols belong to.
#
# The statement after each rejection reports it, so the reference records that
# every form was really executed and really rejected. A form that stopped
# throwing, or threw a different error, fails the whole invocation rather than
# being silently skipped.
$CLICKHOUSE_LOCAL --query "
    SYSTEM START LISTEN QUERIES ALL EXCEPT QUERIES ALL; -- { serverError UNSUPPORTED_METHOD }
    SELECT 'start_except_queries_all_rejected';
    SYSTEM STOP LISTEN QUERIES ALL EXCEPT QUERIES ALL; -- { serverError UNSUPPORTED_METHOD }
    SELECT 'stop_except_queries_all_rejected';
    SYSTEM START LISTEN QUERIES ALL EXCEPT QUERIES DEFAULT; -- { serverError UNSUPPORTED_METHOD }
    SELECT 'start_except_queries_default_rejected';
    SYSTEM STOP LISTEN QUERIES ALL EXCEPT QUERIES DEFAULT; -- { serverError UNSUPPORTED_METHOD }
    SELECT 'stop_except_queries_default_rejected';
"

# Custom protocols are not managed by clickhouse-local at all, so excluding
# only that group leaves both managed listeners and the request is accepted.
#
# `getServerPort` reads the port registry, which is written only after a
# listener has been bound, verified and started, and it throws
# `CLUSTER_DOESNT_EXIST` for a protocol that was never started. So the pair of
# positive ports below is produced only when `EXCEPT QUERIES CUSTOM` started
# *both* listeners; had either been skipped, its lookup would have failed.
# OS-assigned ports (`0`) avoid collisions with parallel jobs, and a single
# explicit `--listen_host` keeps the port registry unambiguous.
$CLICKHOUSE_LOCAL --listen_host 127.0.0.1 --tcp_port 0 --http_port 0 --query "
    SYSTEM START LISTEN QUERIES ALL EXCEPT QUERIES CUSTOM;
    SELECT getServerPort('tcp_port') > 0, getServerPort('http_port') > 0;
    SYSTEM STOP LISTEN QUERIES ALL EXCEPT QUERIES CUSTOM;
    SELECT 'both_listeners_stopped';
"
