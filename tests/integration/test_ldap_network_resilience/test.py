import ipaddress
import logging
import os
import threading
import time

import pytest

from helpers.cluster import ClickHouseCluster, get_docker_compose_path, run_and_check
from helpers.config_manager import ConfigManager

DOCKER_COMPOSE_PATH = get_docker_compose_path()

cluster = ClickHouseCluster(__file__)

node = cluster.add_instance(
    "node",
    main_configs=["configs/ldap_servers.xml"],
    user_configs=["configs/users.xml"],
    with_ldap=True,
    # The profiler period is enabled after startup, which restarts the node.
    stay_alive=True,
    # A fixed address keeps the RFC 3484 ordering of the resolved addresses in the failover test
    # independent of the address that docker assigns to the LDAP container.
    ipv4_address="10.5.201.10",
)

# The part of the message that `AccessControl` logs when `unreachable_cooldown` rejects a login.
COOLDOWN_LOG_LINE = "because of 'unreachable_cooldown'"


def wait_openldap2_ready(timeout=180):
    openldap2_docker_id = cluster.get_instance_docker_id("openldap2")
    start = time.time()
    attempts = 0
    logging.info("Waiting for openldap2 readiness")
    while time.time() - start < timeout:
        attempts += 1
        try:
            cluster.exec_in_container(
                openldap2_docker_id,
                [
                    "bash",
                    "-c",
                    "test -f /tmp/.openldap-initialized"
                    " && /opt/bitnami/openldap/bin/ldapsearch -x -H ldap://localhost:1389"
                    " -D cn=admin,dc=referral,dc=org -w clickhouse -b dc=referral,dc=org"
                    " | grep -c '^dn: cn=janedoe,ou=users,dc=referral,dc=org$'"
                    " | grep 1 >> /dev/null",
                ],
                user="root",
            )
            logging.info("openldap2 is ready")
            return
        except Exception as ex:
            if attempts % 10 == 0:
                logging.info("openldap2 not ready after %s attempts: %s", attempts, str(ex))
            else:
                logging.debug("openldap2 not ready yet: %s", str(ex))
            time.sleep(1)
    raise Exception("Timed out waiting for openldap2")


@pytest.fixture(scope="module", autouse=True)
def ldap_cluster():
    docker_compose_ldap2 = os.path.join(
        DOCKER_COMPOSE_PATH, "docker_compose_ldap2.yml"
    )
    try:
        cluster.start()
        if not node.is_built_with_memory_sanitizer():
            # The sampling query profiler is unavailable in MemorySanitizer builds, so the period is
            # set to zero in the config and enabled only for builds that support it.
            node.replace_in_config(
                "/etc/clickhouse-server/config.d/ldap_servers.xml",
                "<global_profiler_real_time_period_ns>0</global_profiler_real_time_period_ns>",
                "<global_profiler_real_time_period_ns>1000000000</global_profiler_real_time_period_ns>",
            )
            node.restart_clickhouse()
        # A second LDAP server serves dc=referral,dc=org and refers any other suffix to
        # `openldap:1389`, which the referral test blocks to emulate an unreachable referral target.
        run_and_check(
            cluster.compose_cmd(
                "-f",
                docker_compose_ldap2,
                "up",
                "--force-recreate",
                "-d",
                "--no-build",
            )
        )
        wait_openldap2_ready()
        yield cluster
    finally:
        run_and_check(
            cluster.compose_cmd("-f", docker_compose_ldap2, "down", "--volumes"),
            nothrow=True,
        )
        cluster.shutdown()


def iptables(address, add):
    """Silently drop everything the instance sends to this address, so that connecting to it
    stalls until the connection timeout instead of failing right away."""
    node.exec_in_container(
        [
            "iptables",
            "--wait",
            "-A" if add else "-D",
            "OUTPUT",
            "-d",
            address,
            "-j",
            "DROP",
        ],
        user="root",
    )


def add_host(hostname, address):
    node.exec_in_container(
        ["bash", "-c", f"printf '%s {hostname}\\n' {address} >> /etc/hosts"],
        user="root",
    )


def remove_host(hostname):
    # `/etc/hosts` is bind-mounted into the container, so it can only be rewritten in place:
    # `sed -i` renames its temporary file over it and fails with `Device or resource busy`.
    node.exec_in_container(
        [
            "bash",
            "-c",
            f"grep -v ' {hostname}$' /etc/hosts > /tmp/hosts && cat /tmp/hosts > /etc/hosts && rm /tmp/hosts",
        ],
        user="root",
    )


def probe_blackhole(server_ip):
    """An address for the black hole below. The resolver sorts the addresses of a host by the
    longest prefix they share with the source address (RFC 3484 rule 9), and the failover test
    needs the black hole sorted deterministically in front of the LDAP address, so the black hole
    has to share a strictly longer prefix with the instance than the LDAP server does."""
    client_address = int(ipaddress.IPv4Address(node.ip_address))
    server = int(ipaddress.IPv4Address(server_ip))
    server_prefix = 32 - (client_address ^ server).bit_length()
    for delta in range(1, 1 << max(0, 31 - server_prefix)):
        candidate = client_address ^ delta
        # The lowest and the highest address of a subnet, and the conventional address of the
        # gateway (the network address plus one), are never used as the black hole.
        if candidate & 0xFF in (0, 1, 255) or candidate == server:
            continue
        return str(ipaddress.IPv4Address(candidate))
    raise RuntimeError("Cannot find an address for the black hole")


def authenticate(user, password="qwerty"):
    return node.query("SELECT currentUser()", user=user, password=password).strip()




def test_unreachable_address_does_not_block_authentication():
    ldap_ip = cluster.get_instance_ip("openldap")
    blackhole = probe_blackhole(ldap_ip)
    iptables(blackhole, add=True)
    add_host("ldap-multi", blackhole)
    add_host("ldap-multi", ldap_ip)
    try:
        resolved = node.exec_in_container(["getent", "ahosts", "ldap-multi"])
        assert resolved.split()[0] == blackhole, (
            f"The resolver has to return the black hole {blackhole} first:\n{resolved}"
        )

        start = time.time()
        assert authenticate("user_failover") == "user_failover"
        elapsed = time.time() - start
        assert elapsed < 15, f"Authentication took {elapsed} seconds"
    finally:
        remove_host("ldap-multi")
        iptables(blackhole, add=False)


def test_unreachable_cooldown_rejects_subsequent_logins_fast():
    blackhole = probe_blackhole(cluster.get_instance_ip("openldap"))
    iptables(blackhole, add=True)
    add_host("ldap-blackhole", blackhole)
    try:
        rejected_before = int(node.count_in_log(COOLDOWN_LOG_LINE))
        start = time.time()
        error = node.query_and_get_error(
            "SELECT currentUser()", user="user_breaker", password="qwerty"
        )
        first_elapsed = time.time() - start
        # `network_timeout` is 10 seconds, so the first attempt cannot take longer than that.
        # The periodic profiler signal is blocked during authentication, so it does not interrupt
        # the connect before the timeout expires.
        assert first_elapsed < 25, f"The first attempt took {first_elapsed} seconds"
        assert "Authentication failed" in error, error
        assert int(node.count_in_log(COOLDOWN_LOG_LINE)) == rejected_before, (
            "The first attempt must not be rejected by the breaker"
        )

        # An empty password is rejected by the LDAP method without contacting the server, so the
        # open breaker must not prevent the later local plaintext method from accepting the user.
        assert (
            authenticate("user_breaker_empty_password", password="")
            == "user_breaker_empty_password"
        )

        start = time.time()
        error = node.query_and_get_error(
            "SELECT currentUser()", user="user_breaker", password="qwerty"
        )
        second_elapsed = time.time() - start
        # The reason must not leak to the client: ClickHouse replaces every authentication failure
        # with the same generic message, so only the server log may name the breaker.
        assert "Authentication failed" in error, error
        assert "unreachable" not in error, error
        assert int(node.count_in_log(COOLDOWN_LOG_LINE)) > rejected_before, (
            "The rejection by 'unreachable_cooldown' is not logged"
        )
        assert int(node.count_in_log("is unreachable (last error:")) > 0
        assert second_elapsed < 2, f"The second attempt took {second_elapsed} seconds"
    finally:
        remove_host("ldap-blackhole")
        iptables(blackhole, add=False)


def test_successful_bind_clears_breaker_when_search_fails():
    proxy_path = os.path.join(
        os.path.dirname(__file__), "bind_search_failure_proxy.py"
    )
    node.copy_file_to_container(proxy_path, "/tmp/bind_search_failure_proxy.py")
    node.exec_in_container(["python3", "/tmp/bind_search_failure_proxy.py"], detach=True)
    results = []

    def held_login():
        try:
            results.append(("ok", authenticate("user_bind_contact")))
        except Exception as error:
            results.append(("error", str(error)))

    login_thread = threading.Thread(target=held_login)
    login_started = False
    try:
        wait_for_file("/tmp/bind_search_failure_proxy.ready")
        rejected_before = int(node.count_in_log(COOLDOWN_LOG_LINE))
        # The first login is admitted while the breaker is closed and is held after sending its
        # bind request.
        login_started = True
        login_thread.start()
        wait_for_file("/tmp/bind_search_failure_proxy.bind_held")

        # This connection is reset, so the login fails during the bind and arms the breaker after
        # the first login has already passed the breaker check.
        error = node.query_and_get_error(
            "SELECT currentUser()", user="user_bind_contact", password="qwerty"
        )
        assert "Authentication failed" in error, error

        # Let the held bind succeed after the failure, then fail the search that follows it.
        node.exec_in_container(
            ["touch", "/tmp/bind_search_failure_proxy.release"], user="root"
        )
        login_thread.join(timeout=30)
        assert not login_thread.is_alive(), "The held login did not finish"
        assert len(results) == 1 and results[0][0] == "error", results
        assert "Authentication failed" in results[0][1], results

        # The successful bind is newer than the failure, so the breaker must be cleared and the
        # next login must reach the healthy server instead of being rejected by the cooldown.
        assert int(node.count_in_log(COOLDOWN_LOG_LINE)) == rejected_before, (
            "A successful bind must clear a breaker armed by an older failure"
        )
        assert authenticate("user_bind_contact") == "user_bind_contact"
    finally:
        node.exec_in_container(
            ["touch", "/tmp/bind_search_failure_proxy.release"],
            user="root",
            nothrow=True,
        )
        if login_started:
            login_thread.join(timeout=30)
        node.exec_in_container(
            [
                "bash",
                "-c",
                "if test -f /tmp/bind_search_failure_proxy.pid; then kill $(cat /tmp/bind_search_failure_proxy.pid); fi; "
                "rm -f /tmp/bind_search_failure_proxy.pid /tmp/bind_search_failure_proxy.ready "
                "/tmp/bind_search_failure_proxy.bind_held /tmp/bind_search_failure_proxy.release "
                "/tmp/bind_search_failure_proxy.py",
            ],
            user="root",
        )


def test_oversized_password_does_not_open_breaker():
    proxy_path = os.path.join(os.path.dirname(__file__), "oversized_bind_proxy.py")
    node.copy_file_to_container(proxy_path, "/tmp/oversized_bind_proxy.py")
    node.exec_in_container(["python3", "/tmp/oversized_bind_proxy.py"], detach=True)
    try:
        wait_for_file("/tmp/oversized_bind_proxy.ready")
        rejected_before = int(node.count_in_log(COOLDOWN_LOG_LINE))
        connection_errors_before = int(node.count_in_log("Can't contact LDAP server"))
        # The client rejects a bind request larger than its local limit before any connection is
        # made. Without the limit the proxy would reset the connection, libldap would report
        # `LDAP_SERVER_DOWN`, and the breaker would reject the following valid login.
        error = node.query_and_get_error(
            "SELECT currentUser()", user="user_oversized", password="x" * 50000
        )
        assert "Authentication failed" in error, error
        assert (
            int(node.count_in_log("Can't contact LDAP server")) == connection_errors_before
        ), "An oversized password must be rejected before the bind reaches the directory"
        assert authenticate("user_oversized") == "user_oversized"
        assert int(node.count_in_log(COOLDOWN_LOG_LINE)) == rejected_before, (
            "An oversized password must not open the breaker"
        )
    finally:
        node.exec_in_container(
            [
                "bash",
                "-c",
                "if test -f /tmp/oversized_bind_proxy.pid; then kill $(cat /tmp/oversized_bind_proxy.pid); fi; "
                "rm -f /tmp/oversized_bind_proxy.pid /tmp/oversized_bind_proxy.ready "
                "/tmp/oversized_bind_proxy.py",
            ],
            user="root",
        )


def test_profiler_signal_does_not_fail_valid_login():
    if node.is_built_with_memory_sanitizer():
        pytest.skip("The sampling query profiler is unavailable under MemorySanitizer")

    proxy_path = os.path.join(os.path.dirname(__file__), "slow_ldap_proxy.py")
    node.copy_file_to_container(proxy_path, "/tmp/slow_ldap_proxy.py")
    node.exec_in_container(["python3", "/tmp/slow_ldap_proxy.py"], detach=True)
    try:
        # Wait until the proxy accepts connections.
        deadline = time.time() + 10
        while True:
            try:
                node.exec_in_container(
                    [
                        "python3",
                        "-c",
                        "import socket; socket.create_connection(('127.0.0.1', 2389), 0.2).close()",
                    ]
                )
                break
            except Exception:
                if time.time() >= deadline:
                    raise
                time.sleep(0.1)

        # The proxy delays the bind response by two seconds, so the one-second profiler timer fires
        # while the login waits for the response.
        assert authenticate("user_delayed") == "user_delayed"
    finally:
        node.exec_in_container(
            [
                "bash",
                "-c",
                "if test -f /tmp/slow_ldap_proxy.pid; then kill $(cat /tmp/slow_ldap_proxy.pid); rm -f /tmp/slow_ldap_proxy.pid; fi; rm -f /tmp/slow_ldap_proxy.py",
            ],
            user="root",
        )


def test_referral_failure_does_not_open_breaker():
    proxy_path = os.path.join(os.path.dirname(__file__), "closing_ldap_proxy.py")
    node.copy_file_to_container(proxy_path, "/tmp/closing_ldap_proxy.py")
    node.exec_in_container(["python3", "/tmp/closing_ldap_proxy.py"], detach=True)
    try:
        wait_for_file("/tmp/closing_ldap_proxy.ready")
        # Referrals returned by openldap2 point to `openldap:1389`. Mapping that name to the local
        # proxy makes the referral connection close while the search is in progress.
        add_host("openldap", "127.0.0.1")
        resolved = node.exec_in_container(["getent", "ahosts", "openldap"])
        assert resolved.split()[0] == "127.0.0.1", (
            f"The referral target has to resolve to the local proxy:\n{resolved}"
        )

        rejected_before = int(node.count_in_log(COOLDOWN_LOG_LINE))
        connection_errors_before = int(node.count_in_log("Can't contact LDAP server"))
        # The search base dc=example,dc=org is not served by openldap2, so it returns a referral.
        # The referral connection failure must not be attributed to the configured openldap2 server.
        error = node.query_and_get_error(
            "SELECT currentUser()", user="example", password="qwerty"
        )
        assert "Authentication failed" in error, error
        assert int(node.count_in_log("Can't contact LDAP server")) > connection_errors_before, (
            "The login must fail because the referral connection is closed"
        )
        assert int(node.count_in_log(COOLDOWN_LOG_LINE)) == rejected_before, (
            "A failing referral must not open the breaker for the configured server"
        )
        # This user's search stays on openldap2 (dc=referral,dc=org) and must not be rejected.
        assert authenticate("referral") == "referral"
    finally:
        remove_host("openldap")
        node.exec_in_container(
            [
                "bash",
                "-c",
                "if test -f /tmp/closing_ldap_proxy.pid; then kill $(cat /tmp/closing_ldap_proxy.pid); fi; "
                "rm -f /tmp/closing_ldap_proxy.pid /tmp/closing_ldap_proxy.ready /tmp/closing_ldap_proxy.py",
            ],
            user="root",
        )


def wait_for_file(path, timeout=10):
    deadline = time.time() + timeout
    while not node.file_exists_in_container(path):
        if time.time() >= deadline:
            raise AssertionError(f"Timed out waiting for {path}")
        time.sleep(0.1)


def test_reload_cooldown_applies_to_in_flight_failure():
    proxy_path = os.path.join(os.path.dirname(__file__), "hold_ldap_proxy.py")
    node.copy_file_to_container(proxy_path, "/tmp/hold_ldap_proxy.py")
    node.exec_in_container(["python3", "/tmp/hold_ldap_proxy.py"], detach=True)
    results = []

    def login():
        try:
            results.append(("ok", authenticate("user_reload")))
        except Exception as error:
            results.append(("error", str(error)))

    login_thread = threading.Thread(target=login)
    login_started = False
    try:
        wait_for_file("/tmp/hold_ldap_proxy.ready")
        rejected_before = int(node.count_in_log(COOLDOWN_LOG_LINE))
        login_started = True
        login_thread.start()
        wait_for_file("/tmp/hold_ldap_proxy.connected")

        with ConfigManager() as config_manager:
            config_manager.add_main_config(
                node, "configs/ldap_servers_reload_cooldown.xml"
            )
            node.exec_in_container(["touch", "/tmp/hold_ldap_proxy.release"], user="root")
            login_thread.join(timeout=30)
            assert not login_thread.is_alive(), "The held login did not finish"
            assert len(results) == 1 and results[0][0] == "error", results
            assert "Authentication failed" in results[0][1], results

            # The failure must use the reloaded cooldown, not the 60 seconds that were active
            # when the login started.
            error = node.query_and_get_error(
                "SELECT currentUser()", user="user_reload", password="qwerty"
            )
            assert "Authentication failed" in error, error
            assert int(node.count_in_log(COOLDOWN_LOG_LINE)) > rejected_before

            # Once the new cooldown expires, the login must contact the server again and succeed.
            deadline = time.time() + 15
            while True:
                try:
                    assert authenticate("user_reload") == "user_reload"
                    break
                except Exception:
                    if time.time() >= deadline:
                        raise
                    time.sleep(0.2)
    finally:
        node.exec_in_container(
            ["touch", "/tmp/hold_ldap_proxy.release"], user="root", nothrow=True
        )
        if login_started:
            login_thread.join(timeout=30)
        node.exec_in_container(
            [
                "bash",
                "-c",
                "if test -f /tmp/hold_ldap_proxy.pid; then kill $(cat /tmp/hold_ldap_proxy.pid); fi; "
                "rm -f /tmp/hold_ldap_proxy.pid /tmp/hold_ldap_proxy.ready "
                "/tmp/hold_ldap_proxy.connected /tmp/hold_ldap_proxy.release /tmp/hold_ldap_proxy.py",
            ],
            user="root",
        )


def test_verification_cache_survives_config_reload():
    assert authenticate("user_cached") == "user_cached"

    ldap_ip = cluster.get_instance_ip("openldap")
    iptables(ldap_ip, add=True)
    try:
        # The cached verification is used, so blocking the server changes nothing yet.
        assert authenticate("user_cached") == "user_cached"

        # Before the fix, the reload discarded every cached verification, and this login would
        # contact the blocked server and fail after `network_timeout`.
        node.query("SYSTEM RELOAD CONFIG")
        assert authenticate("user_cached") == "user_cached"

        # A change of a parameter that participates in the cache hash must invalidate the
        # preserved entry, even though the entry itself survives the reload.
        with ConfigManager() as config_manager:
            config_manager.add_main_config(
                node, "configs/ldap_servers_cached_wrong_bind_dn.xml"
            )
            error = node.query_and_get_error(
                "SELECT currentUser()", user="user_cached", password="qwerty"
            )
            # The cached verification is unusable after the parameter change, so the login fails
            # against the blocked server while the client still receives the generic message.
            assert "Authentication failed" in error, error
    finally:
        iptables(ldap_ip, add=False)
