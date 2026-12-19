import logging
import time

import pytest

from concurrent.futures import ThreadPoolExecutor

from helpers.client import QueryRuntimeException
from helpers.cluster import ClickHouseCluster
from helpers.test_tools import TSV, assert_eq_with_retry

cluster = ClickHouseCluster(__file__)
node1 = cluster.add_instance(
    "node1",
    main_configs=["configs/listen_host.xml"],
    with_zookeeper=True,
    ipv6_address="2001:3984:3989::1:1111",
)
node2 = cluster.add_instance(
    "node2",
    main_configs=["configs/listen_host.xml", "configs/dns_update_long.xml"],
    with_zookeeper=True,
    ipv6_address="2001:3984:3989::1:1112",
)
node3 = cluster.add_instance(
    "node3",
    main_configs=["configs/listen_host.xml"],
    with_zookeeper=True,
    ipv6_address="2001:3984:3989::1:1113",
)
node4 = cluster.add_instance(
    "node4",
    main_configs=[
        "configs/remote_servers.xml",
        "configs/listen_host.xml",
        "configs/dns_update_short.xml",
    ],
    with_zookeeper=True,
    ipv6_address="2001:3984:3989::1:1114",
)
# Check SYSTEM CLEAR DNS CACHE on node5 and background cache update on node6
node5 = cluster.add_instance(
    "node5",
    main_configs=["configs/listen_host.xml", "configs/dns_update_long.xml"],
    user_configs=["configs/users_with_hostname.xml"],
    ipv6_address="2001:3984:3989::1:1115",
)
node6 = cluster.add_instance(
    "node6",
    main_configs=["configs/listen_host.xml", "configs/dns_update_short.xml"],
    user_configs=["configs/users_with_hostname.xml"],
    ipv6_address="2001:3984:3989::1:1116",
)
node7 = cluster.add_instance(
    "node7",
    main_configs=["configs/listen_host.xml", "configs/dns_update_long.xml"],
    with_zookeeper=True,
    ipv6_address="2001:3984:3989::1:1117",
    ipv4_address="10.5.95.17",
)
node8 = cluster.add_instance(
    "node8",
    main_configs=[
        "configs/remote_servers_with_disable_dns_setting.xml",
        "configs/listen_host.xml",
        "configs/dns_update_short.xml",
    ],
    # Disable `with_remote_database_disk` as the `test_reload_cluster_config_if_host_address_change` may simulate DNS service outage, causing it to fail to start.
    with_remote_database_disk=False,
    stay_alive=True,
    ipv6_address="2001:3984:3989::1:1118",
)
node9 = cluster.add_instance(
    "node9",
    main_configs=[
        "configs/disable_cache_and_ipv6.xml",
        "configs/listen_host.xml"
    ],
    ipv6_address="2001:3984:3989::1:1119",
)


def _fill_nodes(nodes, table_name):
    for node in nodes:
        node.query(
            """
            DROP DATABASE IF EXISTS test;
            CREATE DATABASE test;
            CREATE TABLE IF NOT EXISTS {0}(date Date, id UInt32)
            ENGINE = ReplicatedMergeTree('/clickhouse/tables/test/{0}', '{1}')
            ORDER BY id PARTITION BY toYYYYMM(date);
            """.format(
                table_name, node.name
            )
        )


@pytest.fixture(scope="module", autouse=True)
def cluster_start():
    try:
        cluster.start()

        _fill_nodes([node1, node2], "test_table_drop")
        _fill_nodes([node3, node4], "test_table_update")

        yield cluster

    except Exception as ex:
        print(ex)
        raise

    finally:
        cluster.shutdown()


@pytest.fixture(scope="function", autouse=True)
def cluster_ready(cluster_start):
    """
    A fixture to check that all nodes in the cluster is up and running.
    Many failures were found after the random-order + flaky testing were run on the file
    """
    try:
        for node in cluster_start.instances.values():
            # Use the default start timeout: sanitizer builds (msan) can take
            # well over 10s to reopen the TCP port after a restart.
            node.wait_for_start()

        yield cluster

    except Exception as ex:
        print(ex)
        raise


# node1 is a source, node2 downloads data
# node2 has long dns_cache_update_period, so dns cache update wouldn't work
def test_ip_change_drop_dns_cache(cluster_ready):
    # Preserve node1 ipv6 before changing it
    node1_ipv6 = node1.ipv6_address
    # In this case we should manually set up the static DNS entries on the source host
    # to exclude resplving addresses automatically added by docker.
    # We use ipv6 for hosts, but resolved DNS entries may contain an unexpected ipv4 address.
    node2.set_hosts([(node1_ipv6, "node1")])
    # drop DNS cache
    node2.query("SYSTEM CLEAR DNS CACHE")
    node2.query("SYSTEM CLEAR CONNECTIONS CACHE")

    # First we check, that normal replication works
    node1.query(
        "INSERT INTO test_table_drop VALUES ('2018-10-01', 1), ('2018-10-02', 2), ('2018-10-03', 3)"
    )
    assert node1.query("SELECT count(*) from test_table_drop") == "3\n"
    assert_eq_with_retry(node2, "SELECT count(*) from test_table_drop", "3")

    # We change source node ip
    node1_new_ipv6 = "2001:3984:3989::1:7777"
    cluster.restart_instance_with_ip_change(node1, node1_new_ipv6)
    node2.set_hosts([(node1_new_ipv6, "node1")])

    # Put some data to source node1
    node1.query(
        "INSERT INTO test_table_drop VALUES ('2018-10-01', 5), ('2018-10-02', 6), ('2018-10-03', 7)"
    )
    # Check that data is placed on node1
    assert node1.query("SELECT count(*) from test_table_drop") == "6\n"

    # Because of DNS cache dest node2 cannot download data from node1
    with pytest.raises(Exception):
        assert_eq_with_retry(node2, "SELECT count(*) from test_table_drop", "6")

    # drop DNS cache
    node2.query("SYSTEM CLEAR DNS CACHE")
    node2.query("SYSTEM CLEAR CONNECTIONS CACHE")
    # Data is downloaded
    assert_eq_with_retry(node2, "SELECT count(*) from test_table_drop", "6")

    # Just to be sure check one more time
    node1.query("INSERT INTO test_table_drop VALUES ('2018-10-01', 8)")
    assert node1.query("SELECT count(*) from test_table_drop") == "7\n"
    assert_eq_with_retry(node2, "SELECT count(*) from test_table_drop", "7")

    # Reset the nodes state
    node1.query("TRUNCATE TABLE test_table_drop")
    node2.query("TRUNCATE TABLE test_table_drop")
    cluster.restart_service("node2")
    cluster.restart_instance_with_ip_change(node1, node1_ipv6)


# node3 is a source, node4 downloads data
# node4 has short dns_cache_update_period, so testing update of dns cache
def test_ip_change_update_dns_cache(cluster_ready):
    # Preserve original IP before change
    node3_ipv6 = node3.ipv6_address
    # First we check, that normal replication works
    node3.query(
        "INSERT INTO test_table_update VALUES ('2018-10-01', 1), ('2018-10-02', 2), ('2018-10-03', 3)"
    )
    assert node3.query("SELECT count(*) from test_table_update") == "3\n"
    assert_eq_with_retry(node4, "SELECT count(*) from test_table_update", "3")

    # We change source node ip
    cluster.restart_instance_with_ip_change(node3, "2001:3984:3989::1:8888")

    # Put some data to source node3
    node3.query(
        "INSERT INTO test_table_update VALUES ('2018-10-01', 5), ('2018-10-02', 6), ('2018-10-03', 7)"
    )

    # Check that data is placed on node3
    assert node3.query("SELECT count(*) from test_table_update") == "6\n"

    curl_result = node4.exec_in_container(["bash", "-c", "curl -s 'node3:8123'"])
    assert curl_result == "Ok.\n"
    cat_resolv = node4.exec_in_container(["bash", "-c", "cat /etc/resolv.conf"])
    print(("RESOLV {}".format(cat_resolv)))

    assert_eq_with_retry(
        node4, "SELECT * FROM remote('node3', 'system', 'one')", "0", sleep_time=0.5
    )

    # Because of DNS cache update, ip of node3 would be updated
    assert_eq_with_retry(
        node4, "SELECT count(*) from test_table_update", "6", sleep_time=3
    )

    # Just to be sure check one more time
    node3.query("INSERT INTO test_table_update VALUES ('2018-10-01', 8)")
    assert node3.query("SELECT count(*) from test_table_update") == "7\n"
    assert_eq_with_retry(node4, "SELECT count(*) from test_table_update", "7")

    # Reset the test state
    node3.query("TRUNCATE TABLE test_table_update")
    node4.query("TRUNCATE TABLE test_table_update")
    cluster.restart_instance_with_ip_change(node3, node3_ipv6)


def test_dns_cache_update(cluster_ready):
    node4.set_hosts([("127.255.255.255", "lost_host")])

    with pytest.raises(QueryRuntimeException):
        node4.query("SELECT * FROM remote('lost_host', 'system', 'one')")

    node4.query(
        "CREATE TABLE distributed_lost_host (dummy UInt8) ENGINE = Distributed(lost_host_cluster, 'system', 'one')"
    )
    with pytest.raises(QueryRuntimeException):
        node4.query("SELECT * FROM distributed_lost_host")

    node4.set_hosts([("127.0.0.1", "lost_host")])

    # Wait a bit until dns cache will be updated
    assert_eq_with_retry(
        node4, "SELECT * FROM remote('lost_host', 'system', 'one')", "0"
    )
    assert_eq_with_retry(node4, "SELECT * FROM distributed_lost_host", "0")

    assert TSV(
        node4.query(
            "SELECT DISTINCT host_name, host_address FROM system.clusters WHERE cluster='lost_host_cluster'"
        )
    ) == TSV("lost_host\t127.0.0.1\n")
    assert TSV(node4.query("SELECT hostName()")) == TSV("node4")

    # Reset the node4 state
    node4.set_hosts([])
    node4.query("DROP TABLE distributed_lost_host")
    # Probably a bug: `SYSTEM CLEAR DNS CACHE` doesn't work with distributed engine
    cluster.restart_service("node4")


@pytest.mark.parametrize("node_name", ["node5", "node6"])
def test_user_access_ip_change(cluster_ready, node_name):
    node = cluster.instances[node_name]
    node_num = node.name[-1]
    # getaddrinfo(...) may hang for a log time without this options
    node.exec_in_container(
        [
            "bash",
            "-c",
            'echo -e "options timeout:1\noptions attempts:2" >> /etc/resolv.conf',
        ],
        privileged=True,
        user="root",
    )

    assert_eq_with_retry(
        node3,
        f"SELECT * FROM remote('{node_name}', 'system', 'one')",
        "0",
        retry_count=10,
        sleep_time=10,
    )

    assert_eq_with_retry(
        node4,
        f"SELECT * FROM remote('{node_name}', 'system', 'one')",
        "0",
        retry_count=10,
        sleep_time=10,
    )

    node3_ipv6 = node3.ipv6_address
    node4_ipv6 = node4.ipv6_address

    node.set_hosts(
        [
            ("127.255.255.255", "node3"),
            (f"2001:3984:3989::1:88{node_num}4", "unknown_host"),
        ],
    )

    # restart the node and return the time taken for restart
    def restart_with_timing(node, new_ip):
        """Restart a single node and return the time taken"""
        start_time = time.time()
        cluster.restart_instance_with_ip_change(node, new_ip)
        elapsed = time.time() - start_time
        return node.name, elapsed

    # restart the nodes concurrently and time each node separately
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(
            pool.map(
                lambda x: restart_with_timing(x[0], x[1]),
                [
                    (node3, f"2001:3984:3989::1:88{node_num}3"),
                    (node4, f"2001:3984:3989::1:88{node_num}4"),
                ],
            )
        )

    # choose the maximum individual restart time for the timing decision
    max_individual_restart = max(elapsed for _, elapsed in results)
    logging.info(f"Slowest node restart: {max_individual_restart:.2f}s")

    if max_individual_restart < 5:
        # Add small buffer to ensure container networking is stable
        time.sleep(1)
        with pytest.raises(QueryRuntimeException):
            node3.query(f"SELECT * FROM remote('{node_name}', 'system', 'one')")
    else:
        # The server restart took more time than expected, so it's probable that the DNS cache has already been reloaded
        logging.warning("Spent too much time on restart, skip short-update test")

    with pytest.raises(QueryRuntimeException):
        node4.query(f"SELECT * FROM remote('{node_name}', 'system', 'one')")
    # now wrong addresses are cached

    node.set_hosts([])
    retry_count = 60
    if node_name == "node5":
        # client is not allowed to connect, so execute it directly in container to send query from localhost
        node.exec_in_container(
            ["bash", "-c", 'clickhouse client -q "SYSTEM CLEAR DNS CACHE"'],
            privileged=True,
            user="root",
        )
        node.exec_in_container(
            ["bash", "-c", 'clickhouse client -q "SYSTEM CLEAR CONNECTIONS CACHE"'],
            privileged=True,
            user="root",
        )
        retry_count = 1

    assert_eq_with_retry(
        node3,
        f"SELECT * FROM remote('{node_name}', 'system', 'one')",
        "0",
        retry_count=retry_count,
        sleep_time=1,
    )
    assert_eq_with_retry(
        node4,
        f"SELECT * FROM remote('{node_name}', 'system', 'one')",
        "0",
        retry_count=retry_count,
        sleep_time=1,
    )
    # Reset the test state to the initial
    cluster.restart_instance_with_ip_change(node3, node3_ipv6)
    cluster.restart_instance_with_ip_change(node4, node4_ipv6)
    if node_name == "node5":
        # Node 5 has internal state changed and must be restarted
        cluster.restart_service(node_name)


def test_host_is_drop_from_cache_after_consecutive_failures(cluster_ready):
    with pytest.raises(QueryRuntimeException):
        node4.query(
            "SELECT * FROM remote('InvalidHostThatDoesNotExist', 'system', 'one')"
        )

    # Note that the list of hosts in variable since lost_host will be there too (and it's dropped and added back)
    # dns_update_short -> dns_max_consecutive_failures set to 6
    assert node4.wait_for_log_line(
        regexp="Code: 198. DB::NetException: Not found address of host: InvalidHostThatDoesNotExist.",
        # There's noize in a normal log, let's search the error log for the exception
        filename="/var/log/clickhouse-server/clickhouse-server.err.log",
    )
    assert node4.wait_for_log_line(
        "Cached hosts not found:.*InvalidHostThatDoesNotExist**",
        repetitions=6,
        timeout=60,
        # <Test> log level could break it, so we're looking far behind
        look_behind_lines=15000,
    )
    assert node4.wait_for_log_line(
        "Cached hosts dropped:.*InvalidHostThatDoesNotExist.*",
        # Again, another fuze for <Test> noize in normal log after possible restart
        look_behind_lines=15000,
    )


def _render_filter_config(allow_ipv4, allow_ipv6):
    config = f"""
    <clickhouse>
        <dns_allow_resolve_names_to_ipv4>{int(allow_ipv4)}</dns_allow_resolve_names_to_ipv4>
        <dns_allow_resolve_names_to_ipv6>{int(allow_ipv6)}</dns_allow_resolve_names_to_ipv6>
    </clickhouse>
    """
    return config


@pytest.mark.parametrize(
    "allow_ipv4, allow_ipv6",
    [
        (True, False),
        (False, True),
        (False, False),
    ],
)
def test_dns_resolver_filter(cluster_ready, allow_ipv4, allow_ipv6):
    node = node7
    host_ipv6 = node.ipv6_address
    host_ipv4 = node.ipv4_address

    node.set_hosts(
        [
            (host_ipv6, "test_host"),
            (host_ipv4, "test_host"),
        ]
    )
    node.replace_config(
        "/etc/clickhouse-server/config.d/dns_filter.xml",
        _render_filter_config(allow_ipv4, allow_ipv6),
    )

    node.query("SYSTEM RELOAD CONFIG")
    node.query("SYSTEM CLEAR DNS CACHE")
    node.query("SYSTEM CLEAR CONNECTIONS CACHE")

    if not allow_ipv4 and not allow_ipv6:
        with pytest.raises(QueryRuntimeException):
            node.query("SELECT * FROM remote('lost_host', 'system', 'one')")
    else:
        node.query("SELECT * FROM remote('test_host', system, one)")
        assert (
            node.query(
                "SELECT ip_address FROM system.dns_cache WHERE hostname='test_host'"
            )
            == f"{host_ipv4 if allow_ipv4 else host_ipv6}\n"
        )

    node.exec_in_container(
        [
            "bash",
            "-c",
            "rm /etc/clickhouse-server/config.d/dns_filter.xml",
        ],
        privileged=True,
        user="root",
    )
    node.query("SYSTEM RELOAD CONFIG")


@pytest.mark.parametrize("disable_internal_dns_cache", [1, 0])
def test_setting_disable_internal_dns_cache(cluster_ready, disable_internal_dns_cache):
    node = node8
    # DNSCacheUpdater has to be created before any scenario that requires
    # DNS resolution (e.g. the loading of tables and clusters config).
    node.replace_in_config(
        "/etc/clickhouse-server/config.d/remote_servers_with_disable_dns_setting.xml",
        "<disable_internal_dns_cache>[10]</disable_internal_dns_cache>",
        f"<disable_internal_dns_cache>{disable_internal_dns_cache}</disable_internal_dns_cache>"
    )
    node.restart_clickhouse()

    if disable_internal_dns_cache == 1:
        assert node.query("SELECT count(*) from system.dns_cache;") == "0\n"
    else:
        assert node.query("SELECT count(*) from system.dns_cache;") != "0\n"

    # Reset the node8 state
    node.replace_in_config(
        "/etc/clickhouse-server/config.d/remote_servers_with_disable_dns_setting.xml",
        "<disable_internal_dns_cache>[10]</disable_internal_dns_cache>",
        "<disable_internal_dns_cache>0</disable_internal_dns_cache>"
    )


def test_reload_cluster_config_if_host_address_change(cluster_ready):
    # `disable_internal_dns_cache` should be false for updating cache,
    # so that we can reload cluster config if host address changes.
    node = node8
    # Back up DNS configuration (resolv.conf and hosts)
    resolv_conf_bak = node.exec_in_container(["bash", "-c", "cat /etc/resolv.conf"])
    hosts_bak = node.exec_in_container(["bash", "-c", "cat /etc/hosts"])
    # Clear DNS configuration to simulate DNS service outage
    node.exec_in_container(["bash", "-c", "echo '' > /etc/resolv.conf",], privileged=True, user="root")
    node.exec_in_container(["bash", "-c", "echo '' > /etc/hosts"], privileged=True, user="root")

    node.restart_clickhouse()

    # Failed to resolve DNS at cluster initialization
    assert node.wait_for_log_line(
        regexp="Cluster: Code: 198. DB::NetException: Not found address of host: node8.",
        filename="/var/log/clickhouse-server/clickhouse-server.err.log",
        timeout=3
    )
    # `is_local` is set to false by default as failure in DNS resolution
    assert node.query("SELECT is_local FROM system.clusters WHERE cluster='test_cluster' AND host_name='node8'") == "0\n"

    # Restore the original DNS configuration to simulate DNS service recovery
    node.exec_in_container(["bash", "-c", f"echo '{resolv_conf_bak}' > /etc/resolv.conf"], privileged=True, user="root")
    node.exec_in_container(["bash", "-c", f"echo '{hosts_bak}' > /etc/hosts"], privileged=True, user="root")
    # Wait until dns cache will be updated (dns_cache_update_period is 10s, so we need enough retries)
    assert_eq_with_retry(node, "SELECT is_local FROM system.clusters WHERE cluster='test_cluster' AND host_name='node8'", "1", retry_count=40)

    # Change the resolved IPs of node8
    log_anchor = node.count_log_lines() + 1
    node.exec_in_container(["bash", "-c", "echo -e '127.0.0.1 node8\n192.168.1.1 node8\n192.168.1.2 node8' > /etc/hosts"], privileged=True, user="root")
    # During this update period, the cluster config was reloaded
    assert node.wait_for_log_line(
        regexp="DNSCacheUpdater: IPs of host name node8 have been changed",
        look_behind_lines=f"+{log_anchor}",
    )
    assert node.query("SELECT is_local FROM system.clusters WHERE cluster='test_cluster' AND host_name='node8'") == "1\n"
    # The row order in system.dns_cache follows the resolver's return order, which is
    # libc-specific (glibc sorts all-IPv4 results per RFC 3484, musl returns /etc/hosts
    # file order), so compare the set of addresses with a deterministic ORDER BY.
    assert node.query("SELECT ip_address FROM system.dns_cache WHERE hostname='node8' ORDER BY ip_address") == "127.0.0.1\n192.168.1.1\n192.168.1.2\n"

    # Change the resolved IPs' order of node8
    node.exec_in_container(["bash", "-c", "echo -e '192.168.1.2 node8\n192.168.1.1 node8\n127.0.0.1 node8' > /etc/hosts"], privileged=True, user="root")
    # `Updated DNS cache` is logged on every tick, so a tick that ended before the write must not count.
    log_anchor = node.count_log_lines() + 1
    # During this update period, the cluster config was not reloaded yet
    assert node.wait_for_log_line(
        regexp="DNSResolver: Updated DNS cache",
        look_behind_lines=f"+{log_anchor}",
    )
    assert node.count_in_log("DNSCacheUpdater: IPs of host name node8 have been changed") == "2\n"
    assert node.query("SELECT is_local FROM system.clusters WHERE cluster='test_cluster' AND host_name='node8'") == "1\n"
    assert node.query("SELECT ip_address FROM system.dns_cache WHERE hostname='node8' ORDER BY ip_address") == "127.0.0.1\n192.168.1.1\n192.168.1.2\n"

    # Reset the node8 state
    node.exec_in_container(["bash", "-c", f"echo '{hosts_bak}' > /etc/hosts"], privileged=True, user="root")

def test_dns_resolver_filter_cache_disabled(cluster_ready):
    node = node9
    node.set_hosts([(node.ipv6_address, "test_host")])
    # query should fail because we disable IPv6 address resolution but provide no IPv4 address
    with pytest.raises(QueryRuntimeException) as e:
        node.query("SELECT * FROM remote('test_host', 'system', 'one')")
    assert "DNS_ERROR" in str(e.value)
    assert "After filtering there are no resolved address for host(test_host)" in str(e.value)


@pytest.mark.parametrize(
    "network, nameservers",
    [
        ("loopback", ["127.0.0.2"]),
        ("none", ["127.0.0.2"]),
        ("loopback", ["127.0.0.2", "127.0.0.2"]),
    ],
)
def test_unreachable_nameserver_fails_fast(cluster_ready, network, nameservers):
    """
    A lookup must fail right away, not after the resolver timeout, when the
    nameserver cannot be reached, as in a sandbox without a network where
    `/etc/resolv.conf` points to a stub resolver of the host which does not
    listen there. Here `clickhouse local` resolves the host name for `fqdn`,
    which is not in `/etc/hosts`, through a nameserver on a loopback port where
    nothing listens (an ICMP port-unreachable error comes back), or in a network
    namespace where the loopback is down (`sendto` fails), also when the same
    nameserver is listed twice. The resolver timeout is 30 s, so the lookup is
    cut by `timeout` if it waits for it.
    https://github.com/ClickHouse/ClickHouse/issues/134703
    """
    script = r"""
set -e
dir=$(mktemp -d)
for ns in $NAMESERVERS; do printf 'nameserver %s\n' "$ns"; done > "$dir/resolv.conf"
printf 'options timeout:30 attempts:1\n' >> "$dir/resolv.conf"
printf '127.0.0.1 localhost\n' > "$dir/hosts"
mount --bind "$dir/resolv.conf" /etc/resolv.conf
mount --bind "$dir/hosts" /etc/hosts
timeout 20 clickhouse local --query 'SELECT fqdn() = hostName()'
"""
    unshare = ["unshare", "--mount"] + (["--net"] if network == "none" else [])
    result = node9.exec_in_container(
        ["env", f"NAMESERVERS={' '.join(nameservers)}"]
        + unshare
        + ["bash", "-c", script],
        privileged=True,
        user="root",
    )
    assert result == "1\n"


@pytest.mark.parametrize("unreachable_first", [True, False])
def test_unreachable_nameserver_does_not_hide_reachable_one(cluster_ready, unreachable_first):
    """
    An unreachable nameserver next to one that answers must not make the lookup
    fail. The ICMP error of a query to the unreachable nameserver must not be
    taken for an error of the answering one. Here `clickhouse local` resolves
    the name of the container (A and AAAA queries) through the embedded DNS of
    Docker and a nameserver on a loopback port where nothing listens, in both
    orders.
    https://github.com/ClickHouse/ClickHouse/issues/134703
    """
    script = r"""
set -e
dir=$(mktemp -d)
reachable=$(awk '$1 == "nameserver" { print $2; exit }' /etc/resolv.conf)
if [ "$UNREACHABLE_FIRST" = 1 ]; then
    printf 'nameserver 127.0.0.2\nnameserver %s\n' "$reachable" > "$dir/resolv.conf"
else
    printf 'nameserver %s\nnameserver 127.0.0.2\n' "$reachable" > "$dir/resolv.conf"
fi
printf 'options timeout:30 attempts:1\n' >> "$dir/resolv.conf"
printf '127.0.0.1 localhost\n' > "$dir/hosts"
mount --bind "$dir/resolv.conf" /etc/resolv.conf
mount --bind "$dir/hosts" /etc/hosts
timeout 20 clickhouse local --http_max_tries=1 --query "SELECT * FROM url('http://node9:8123/ping', 'RawBLOB') FORMAT RawBLOB"
"""
    result = node9.exec_in_container(
        [
            "env",
            f"UNREACHABLE_FIRST={int(unreachable_first)}",
            "unshare",
            "--mount",
            "bash",
            "-c",
            script,
        ],
        privileged=True,
        user="root",
    )
    assert result == "Ok.\n"
