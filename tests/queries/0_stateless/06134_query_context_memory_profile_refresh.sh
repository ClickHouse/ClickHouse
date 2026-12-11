#!/usr/bin/env bash
# Tags: no-sanitizers, long
# Requires the allocation interceptors that sanitizer builds replace.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e
python3 - <<'PYTHON'
import http.client
import os
import shlex
import subprocess
import threading
import urllib.parse
import uuid

client = shlex.split(os.environ['CLICKHOUSE_CLIENT'])
suffix = uuid.uuid4().hex
user = 'context_refresh_' + suffix
owner = 'profile_owner_' + suffix
profile = 'context_profile_' + suffix
payload_size = 8 * 1024 * 1024
stop = threading.Event()
started = threading.Event()
worker_errors = []
updates = 0


def context_payload(size, marker):
    # This unused `String` setting keeps the full payload in `Context`. Its synthetic credential
    # is masked in `session_log`, which otherwise retains the payload again on every login.
    prefix = 'http://user:'
    suffix = '@context.invalid/' + marker
    return prefix + 'x' * (size - len(prefix) - len(suffix)) + suffix


def admin(query, **settings):
    args = client + ['--max_query_size=33554432', '--log_queries=0']
    args += [f'--{key}={value}' for key, value in settings.items()]
    result = subprocess.run(args,
                            input=query, text=True, capture_output=True, timeout=60)
    assert result.returncode == 0, result.stderr
    return result.stdout.strip()


def request(protocol, **limits):
    settings = dict(user=user, query_id=uuid.uuid4().hex, run_query_in_background=1,
                    url_base='', log_comment='', log_queries=0, query_metric_log_interval=0,
                    max_threads=1, max_untracked_memory=0)
    settings.update(limits)
    if protocol == 'native':
        result = subprocess.run(client + [f'--{key}={value}' for key, value in settings.items()],
                                input='SELECT 1', text=True, capture_output=True, timeout=60)
        return result.returncode == 0, result.stdout + result.stderr
    settings['database'] = os.environ['CLICKHOUSE_DATABASE']
    connection = http.client.HTTPConnection(os.environ['CLICKHOUSE_HOST'], int(os.environ['CLICKHOUSE_PORT_HTTP']), timeout=60)
    try:
        connection.request('POST', '/?' + urllib.parse.urlencode(settings), 'SELECT 1')
        response = connection.getresponse()
        return response.status == 200, response.read().decode()
    finally:
        connection.close()


def check_admission(protocol):
    success, output = request(protocol, max_memory_usage_for_user=payload_size // 2)
    assert not success and 'MEMORY_LIMIT_EXCEEDED' in output and 'already allocated' in output, (protocol, output)


def refresh_profiles():
    global updates
    try:
        while not stop.is_set():
            # This profile never applies to the query user, but refreshes the shared profile cache.
            admin(f'CREATE SETTINGS PROFILE {profile} SETTINGS max_threads=1 TO {owner}')
            try:
                if stop.is_set():
                    break
                admin(f'ALTER SETTINGS PROFILE {profile} SETTINGS max_threads=2')
                updates += 1
                started.set()
            finally:
                admin(f'DROP SETTINGS PROFILE {profile}')
    except BaseException as error:
        worker_errors.append(error)
        started.set()


worker = None
try:
    admin(f'CREATE USER {owner}')
    admin(f"CREATE USER {user} SETTINGS url_base='" + context_payload(payload_size, user) + "', log_queries=0, log_query_settings=0")
    admin(f'GRANT SELECT ON *.* TO {user}')
    for protocol in ('native', 'http'):
        check_admission(protocol)
    worker = threading.Thread(target=refresh_profiles)
    worker.start()
    assert started.wait(timeout=60), 'Profile refresh did not start'
    for _ in range(8):
        for protocol in ('native', 'http'):
            assert not worker_errors, worker_errors
            check_admission(protocol)
    assert updates > 0
    print('Native and HTTP setup limits survive unrelated profile refreshes')
finally:
    stop.set()
    if worker:
        # Each in-flight command has a timeout; join before removing the worker's objects.
        worker.join()
    try:
        admin(f"KILL QUERY WHERE user = '{user}' SYNC", kill_throw_if_noop=0)
    finally:
        try:
            admin(f'DROP SETTINGS PROFILE IF EXISTS {profile}')
        finally:
            admin(f'DROP USER IF EXISTS {user}, {owner}')
assert not worker_errors, worker_errors
PYTHON
