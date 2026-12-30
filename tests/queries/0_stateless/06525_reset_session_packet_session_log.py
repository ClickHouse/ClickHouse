#!/usr/bin/env python3

# A successful reset of a session adds a `SessionReset` row to `system.session_log`, with the `auth_id` of
# the login. A refused reset adds no row.

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.realpath(__file__)), "helpers"))
from native_session_client import CLICKHOUSE_DATABASE, NativeSessionClient, expect_error

USER = f"reset_session_log_{CLICKHOUSE_DATABASE}"


def session_log(admin):
    admin.query("SYSTEM FLUSH LOGS session_log")
    return admin.query(
        f"""
        SELECT toString(type), toString(auth_id), toString(interface), settings.2[indexOf(settings.1, 'max_block_size')]
        FROM system.session_log
        WHERE event_date >= yesterday() AND user = '{USER}'
        ORDER BY event_time_microseconds
        """
    )


with NativeSessionClient() as admin:
    admin.query(f"DROP USER IF EXISTS {USER}")
    admin.query(f"CREATE USER {USER} SETTINGS max_block_size = 1111")
    try:
        with NativeSessionClient(user=USER) as client:
            admin.query(f"ALTER USER {USER} SETTINGS max_block_size = 2222")
            client.query("SET max_block_size = 3333")
            client.reset_session()

            client.query("SET readonly = 1")
            expect_error("ACCESS_DENIED", client.reset_session)

            rows = session_log(admin)
            for event_type, _, interface, max_block_size in rows:
                print(event_type, interface, max_block_size)
            print("same auth_id:", len({auth_id for _, auth_id, _, _ in rows}) == 1)
    finally:
        admin.query(f"DROP USER IF EXISTS {USER}")
