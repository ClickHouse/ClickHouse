import io
import re
import subprocess
import urllib.parse
from dataclasses import dataclass

import paramiko
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)
node = cluster.add_instance("node", main_configs=["configs/config.xml"], with_sftp=True)

KNOWN_HOSTS_FILE = "/tmp/sftp_known_hosts"
# One more `sshd` in the container of the server, for which an RSA key signs only by `ssh-rsa`, the algorithm
# with SHA-1, as it is with the servers older than OpenSSH 7.2: both its host key and the keys of the users.
# The files and the users are the same.
OLD_SERVER_PORT = 2223
PARQUET_ROWS = 200000


@dataclass
class Server:
    # `sftp://user@host:port`
    endpoint: str
    # `host:port`
    address: str
    user: str
    password: str
    # The directory of the test files, as an absolute path on the server.
    data: str
    # The host key in the format of the known hosts file: `type base64`.
    host_key: str
    # The RSA host key in the same format. The server has keys of several types.
    rsa_host_key: str
    # The key pair of the client. The public key is in the `authorized_keys` of the user.
    private_key: str
    public_key: str
    # One more key pair of the client, with an RSA key.
    rsa_private_key: str


@pytest.fixture(scope="module")
def sftp(tmp_path_factory):
    try:
        cluster.start()

        # The files are put on the server over SFTP by another implementation of the protocol.
        transport = paramiko.Transport((cluster.sftp_ip, cluster.sftp_port))
        transport.connect(username=cluster.sftp_user, password=cluster.sftp_password)
        client = paramiko.SFTPClient.from_transport(transport)

        server_key = transport.get_remote_server_key()
        host_key = f"{server_key.get_name()} {server_key.get_base64()}"

        key_path = tmp_path_factory.mktemp("sftp_keys") / "id_ed25519"
        subprocess.check_call(
            ["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", str(key_path)]
        )
        private_key = key_path.read_text()
        public_key = " ".join(
            key_path.with_suffix(".pub").read_text().split()[:2]
        )

        def put(path, content):
            if isinstance(content, str):
                content = content.encode()
            client.putfo(io.BytesIO(content), path)

        rsa_key_path = key_path.with_name("id_rsa")
        subprocess.check_call(
            ["ssh-keygen", "-q", "-t", "rsa", "-N", "", "-f", str(rsa_key_path)]
        )
        rsa_private_key = rsa_key_path.read_text()
        rsa_public_key = " ".join(
            rsa_key_path.with_suffix(".pub").read_text().split()[:2]
        )

        home = cluster.sftp_home
        put(f"{home}/.ssh/authorized_keys", f"{public_key}\n{rsa_public_key}\n")

        with client.open(f"{home}/ssh_host_keys/ssh_host_rsa_key.pub") as file:
            rsa_host_key = " ".join(file.read().decode().split()[:2])
        cluster.exec_in_container(
            cluster.get_instance_docker_id(cluster.sftp_host),
            [
                "/usr/sbin/sshd.pam",
                "-e",
                "-f",
                f"{home}/sshd/sshd_config",
                "-h",
                f"{home}/ssh_host_keys/ssh_host_rsa_key",
                "-p",
                str(OLD_SERVER_PORT),
                "-o",
                "HostKeyAlgorithms=ssh-rsa",
                "-o",
                "PubkeyAcceptedAlgorithms=ssh-rsa",
                "-o",
                "PidFile=/tmp/sshd_old.pid",
            ],
            user=cluster.sftp_user,
        )
        cluster.wait_sftp_to_start(port=OLD_SERVER_PORT)

        data = f"{home}/data"
        for directory in ["", "/2025-12", "/2026-01", "/2026-02", "/2026-02/nested"]:
            client.mkdir(data + directory)
        put(f"{data}/a.csv", "id,name\n1,one\n2,two\n3,three\n")
        put(f"{data}/2025-12/part-1.csv", "id,name\n10,x\n")
        put(f"{data}/2026-01/part-1.csv", "id,name\n20,x\n21,y\n")
        put(f"{data}/2026-02/part-1.csv", "id,name\n30,x\n")
        put(f"{data}/2026-02/part-2.csv", "id,name\n31,x\n")
        put(f"{data}/2026-02/other.csv", "id,name\n32,x\n")
        put(f"{data}/2026-02/nested/part-1.csv", "id,name\n40,x\n")
        client.symlink(f"{data}/a.csv", f"{data}/link.csv")
        # Symbolic links to directories: to the directory next to it, and to the directory above itself.
        client.symlink("2026-02", f"{data}/latest")
        client.symlink("..", f"{data}/2026-02/nested/up")
        # A symbolic link that leads nowhere, next to a file.
        client.mkdir(f"{data}/broken")
        put(f"{data}/broken/ok.csv", "id,name\n50,x\n")
        client.symlink(f"{data}/missing.csv", f"{data}/broken/dangling.csv")

        # Several megabytes in many row groups, so that the file is read in parallel and with many requests.
        table = pa.table(
            {
                "id": pa.array(range(PARQUET_ROWS), type=pa.int64()),
                "s": pa.array([f"value {i}" for i in range(PARQUET_ROWS)]),
            }
        )
        parquet = io.BytesIO()
        pq.write_table(table, parquet, row_group_size=10000, compression="NONE")
        put(f"{data}/big.parquet", parquet.getvalue())

        client.close()
        transport.close()

        address = f"{cluster.sftp_host}:{cluster.sftp_port}"
        yield Server(
            endpoint=f"sftp://{cluster.sftp_user}@{address}",
            address=address,
            user=cluster.sftp_user,
            password=cluster.sftp_password,
            data=data,
            host_key=host_key,
            rsa_host_key=rsa_host_key,
            private_key=private_key,
            public_key=public_key,
            rsa_private_key=rsa_private_key,
        )
    finally:
        cluster.shutdown()


def set_known_hosts(content):
    node.exec_in_container(
        ["bash", "-c", f"printf '%s' '{content}' > {KNOWN_HOSTS_FILE}"]
    )


def test_host_key(sftp):
    url = f"{sftp.endpoint}{sftp.data}/a.csv"
    password = f"password = '{sftp.password}'"
    known_host = f"[{cluster.sftp_host}]:{cluster.sftp_port}"
    set_known_hosts("")

    # The server is not known. The error tells the fingerprint of its key to check and to pass as `host_key`.
    error = node.query_and_get_error(f"SELECT count() FROM sftp('{url}', {password})")
    assert "is not known" in error
    fingerprint = re.search(
        r"with the fingerprint (SHA256:[A-Za-z0-9+/]{43})", error
    ).group(1)
    assert (
        node.query(
            f"SELECT count() FROM sftp('{url}', {password}, host_key = '{fingerprint}')"
        )
        == "3\n"
    )

    error = node.query_and_get_error(
        f"SELECT count() FROM sftp('{url}', {password}, host_key = 'SHA256:{'A' * 43}')"
    )
    assert "is not the expected one" in error
    assert fingerprint in error

    # The key as it is written in the known hosts file.
    assert (
        node.query(
            f"SELECT count() FROM sftp('{url}', {password}, host_key = '{sftp.host_key}')"
        )
        == "3\n"
    )
    # Another key of the same type.
    error = node.query_and_get_error(
        f"SELECT count() FROM sftp('{url}', {password}, host_key = '{sftp.public_key}')"
    )
    assert "is not the expected one" in error

    assert (
        node.query(
            f"SELECT count() FROM sftp('{url}', {password})",
            settings={"sftp_strict_host_key_checking": 0},
        )
        == "3\n"
    )

    # The known hosts file is read on every connection.
    try:
        set_known_hosts(f"{known_host} {sftp.host_key}\n")
        assert node.query(f"SELECT count() FROM sftp('{url}', {password})") == "3\n"

        # The `url` table function reads the `sftp://` URLs with the credentials in the URL.
        quoted_password = urllib.parse.quote(sftp.password, safe="")
        assert (
            node.query(
                f"SELECT count() FROM url('sftp://{sftp.user}:{quoted_password}@{sftp.address}{sftp.data}/a.csv')"
            )
            == "3\n"
        )

        # A key that contradicts the known hosts file is refused even without the strict checking.
        set_known_hosts(f"{known_host} {sftp.public_key}\n")
        error = node.query_and_get_error(
            f"SELECT count() FROM sftp('{url}', {password})",
            settings={"sftp_strict_host_key_checking": 0},
        )
        assert "has changed" in error
    finally:
        set_known_hosts("")


def test_old_server(sftp):
    password = f"password = '{sftp.password}'"
    path = f"{sftp.data}/a.csv"
    old_url = f"sftp://{sftp.user}@{cluster.sftp_host}:{OLD_SERVER_PORT}{path}"
    other_key = f"ssh-rsa {paramiko.RSAKey.generate(2048).get_base64()}"

    # The type of the expected key tells which algorithms to ask the server for. An RSA key signs with SHA-2,
    # and the server that has only the algorithm with SHA-1 is read as well. The key is checked in both cases.
    for url in (f"{sftp.endpoint}{path}", old_url):
        assert (
            node.query(
                f"SELECT count() FROM sftp('{url}', {password}, host_key = '{sftp.rsa_host_key}')"
            )
            == "3\n"
        )
        error = node.query_and_get_error(
            f"SELECT count() FROM sftp('{url}', {password}, host_key = '{other_key}')"
        )
        assert "is not the expected one" in error

        # So is an RSA key of the user: it signs with SHA-2 where the server takes it.
        assert (
            node.query(
                f"SELECT count() FROM sftp('{url}', private_key = '{sftp.rsa_private_key}', host_key = '{sftp.rsa_host_key}')"
            )
            == "3\n"
        )

    # Without the type of the key, the algorithm with SHA-1 is not asked for.
    error = node.query_and_get_error(
        f"SELECT count() FROM sftp('{old_url}', {password})",
        settings={"sftp_strict_host_key_checking": 0},
    )
    assert "NETWORK_ERROR" in error


def test_authentication(sftp):
    path = f"{sftp.data}/a.csv"
    host_key = f"host_key = '{sftp.host_key}'"

    # The password in the URL is percent-encoded.
    quoted_password = urllib.parse.quote(sftp.password, safe="")
    assert (
        node.query(
            f"SELECT count() FROM sftp('sftp://{sftp.user}:{quoted_password}@{sftp.address}{path}', {host_key})"
        )
        == "3\n"
    )
    assert (
        node.query(
            f"SELECT count() FROM sftp('sftp://{sftp.address}{path}', user = '{sftp.user}', password = '{sftp.password}', {host_key})"
        )
        == "3\n"
    )
    assert (
        node.query(
            f"SELECT count() FROM sftp('{sftp.endpoint}{path}', private_key = '{sftp.private_key}', {host_key})"
        )
        == "3\n"
    )

    error = node.query_and_get_error(
        f"SELECT count() FROM sftp('{sftp.endpoint}{path}', password = 'wrong', {host_key})"
    )
    assert "has rejected the authentication" in error

    # A server does not use the keys of its own OS account, and the user name is required.
    error = node.query_and_get_error(
        f"SELECT count() FROM sftp('{sftp.endpoint}{path}', {host_key})"
    )
    assert "has rejected the authentication" in error
    error = node.query_and_get_error(
        f"SELECT count() FROM sftp('sftp://{sftp.address}{path}', password = '{sftp.password}', {host_key})"
    )
    assert "The user name" in error


def test_local_ssh_configuration(sftp):
    # `clickhouse-local` reads the configuration files of `ssh` of its user, as `ssh` does. A server does not.
    path = f"{sftp.data}/a.csv"
    # The home directory of the OS user that runs both `clickhouse-local` and the server in the container
    # (the user of the tests, not necessarily `root`), as libssh finds it: from the user database, otherwise `$HOME`.
    home = node.exec_in_container(
        [
            "bash",
            "-c",
            'h=$(getent passwd "$(id -u)" | cut -d: -f6); printf "%s" "${h:-$HOME}"',
        ]
    ).strip()
    assert home, "The OS user of the container has no home directory"
    directory = f"{home.rstrip('/')}/.ssh"
    files = {
        "config": f"""
Host warehouse
    UserKnownHostsFile {directory}/sftp_test_known_hosts

Host unverified
    UserKnownHostsFile /dev/null
    StrictHostKeyChecking no

Host behind-a-jump-host
    ProxyJump jump.example.com

Host warehouse unverified {cluster.sftp_host}
    HostName {cluster.sftp_host}
    Port {cluster.sftp_port}
    User {sftp.user}
    IdentityFile {directory}/sftp_test_key
    IdentitiesOnly yes
""",
        "sftp_test_key": sftp.private_key,
        "sftp_test_known_hosts": f"[{cluster.sftp_host}]:{cluster.sftp_port} {sftp.host_key}\n",
    }

    def local(query):
        return node.exec_in_container(
            ["bash", "-c", 'clickhouse local --query "$0" 2>&1 || true', query]
        )

    try:
        for name, content in files.items():
            node.exec_in_container(
                [
                    "bash",
                    "-c",
                    f"mkdir -p {directory} && (umask 077 && printf '%s' \"$0\" > {directory}/{name})",
                    content,
                ]
            )

        # The name of the server, the port, the user, the key and the known hosts file are in the configuration.
        assert local(f"SELECT count() FROM sftp('sftp://warehouse{path}')") == "3\n"

        # What is in the URL takes precedence: it is another server, the one on another port.
        error = local(
            f"SELECT count() FROM sftp('sftp://warehouse:{OLD_SERVER_PORT}{path}')"
        )
        assert (
            f"{sftp.user}@{cluster.sftp_host}:{OLD_SERVER_PORT} according to the configuration files"
            in error
        )

        # `StrictHostKeyChecking no` of the configuration does not let a server with an unknown key in.
        query = f"SELECT count() FROM sftp('sftp://unverified{path}')"
        assert "is not known" in local(query)
        assert local(f"{query} SETTINGS sftp_strict_host_key_checking = 0") == "3\n"

        error = local(f"SELECT count() FROM sftp('sftp://behind-a-jump-host{path}')")
        assert "`ProxyJump jump.example.com`" in error
        assert "is not supported" in error

        # The server has the same files in the home directory of its OS user, and it does not take the key from there.
        error = node.query_and_get_error(
            f"SELECT count() FROM sftp('{sftp.endpoint}{path}', host_key = '{sftp.host_key}')"
        )
        assert "has rejected the authentication" in error
    finally:
        node.exec_in_container(
            ["bash", "-c", f"cd {directory} && rm -f {' '.join(files)}"]
        )


def test_globs(sftp):
    auth = f"private_key = '{sftp.private_key}', host_key = '{sftp.host_key}'"

    # Only the directories that can match are listed.
    assert node.query(
        f"SELECT _path, _file, _size, id FROM sftp('{sftp.endpoint}{sftp.data}/2026-*/part-*.csv', {auth}) ORDER BY ALL"
    ) == (
        f"{sftp.data}/2026-01/part-1.csv\tpart-1.csv\t18\t20\n"
        f"{sftp.data}/2026-01/part-1.csv\tpart-1.csv\t18\t21\n"
        f"{sftp.data}/2026-02/part-1.csv\tpart-1.csv\t13\t30\n"
        f"{sftp.data}/2026-02/part-2.csv\tpart-2.csv\t13\t31\n"
    )

    assert (
        node.query(
            f"SELECT count(), uniqExact(_path) FROM sftp('{sftp.endpoint}{sftp.data}/**/part-{{1,2}}.csv', {auth})"
        )
        == "6\t5\n"
    )

    # A path whose only wildcard is one `{...}` group is a list of explicit keys: the initiator of `sftpCluster`
    # asks for the size of each file and sends it to the worker, which reads the file up to it.
    assert node.query(
        f"SELECT _path, _size, id FROM sftpCluster('cluster_simple', '{sftp.endpoint}{sftp.data}/2026-02/part-{{1,2}}.csv', {auth}) ORDER BY ALL"
    ) == (
        f"{sftp.data}/2026-02/part-1.csv\t13\t30\n"
        f"{sftp.data}/2026-02/part-2.csv\t13\t31\n"
    )

    # A path that starts with `/~/` is relative to the home directory. A symbolic link to a file is a file.
    assert (
        node.query(
            f"SELECT _file, count() FROM sftp('{sftp.endpoint}/~/data/*.csv', {auth}) GROUP BY _file ORDER BY _file"
        )
        == "a.csv\t3\nlink.csv\t3\n"
    )

    # Repeated separators are the same as one, as they are for the server: before a wildcard, after it,
    # and in a path without wildcards. So are `.` and `..` before the first wildcard.
    assert node.query(
        f"SELECT DISTINCT _path FROM sftp('{sftp.endpoint}/{sftp.data}//2026-*//part-*.csv', {auth}) ORDER BY _path"
    ) == (
        f"{sftp.data}/2026-01/part-1.csv\n"
        f"{sftp.data}/2026-02/part-1.csv\n"
        f"{sftp.data}/2026-02/part-2.csv\n"
    )
    assert (
        node.query(
            f"SELECT _file, count() FROM sftp('{sftp.endpoint}//~//data//*.csv', {auth}) GROUP BY _file ORDER BY _file"
        )
        == "a.csv\t3\nlink.csv\t3\n"
    )
    assert (
        node.query(
            f"SELECT _path, count() FROM sftp('{sftp.endpoint}/{sftp.data}//2026-01///part-1.csv', {auth}) GROUP BY _path"
        )
        == f"{sftp.data}/2026-01/part-1.csv\t2\n"
    )
    assert (
        node.query(
            f"SELECT count() FROM sftp('{sftp.endpoint}{sftp.data}/./2026-01/../2026-0{{1,2}}/part-?.csv', {auth})"
        )
        == "4\n"
    )

    # A path whose only wildcard is one group of alternatives is read as the paths of the alternatives,
    # so the server resolves `.` in them. With one more wildcard the path is compared with the listings
    # of directories, which have no `.`: it is refused, because it would silently leave the files of `.` out.
    assert (
        node.query(
            f"SELECT sum(id), uniqExact(_path) FROM sftp('{sftp.endpoint}{sftp.data}/2026-02/{{.,nested}}/part-1.csv', {auth})"
        )
        == "70\t2\n"
    )
    error = node.query_and_get_error(
        f"SELECT sum(id) FROM sftp('{sftp.endpoint}{sftp.data}/2026-02/{{.,nested}}/part-*.csv', {auth})"
    )
    assert "BAD_ARGUMENTS" in error

    # A symbolic link to a directory is followed where the path names it or a wildcard other than `**` matches it,
    # and the files have the link in their paths. Such a path has as many levels as it has components, so the link
    # to the directory above itself does not make the listing endless. A path with `**` lists the whole tree and
    # does not go through the links to directories: see the count for `**/part-{1,2}.csv` above.
    assert node.query(
        f"SELECT DISTINCT _path FROM sftp('{sftp.endpoint}{sftp.data}/*/part-2.csv', {auth}) ORDER BY _path"
    ) == (
        f"{sftp.data}/2026-02/part-2.csv\n"
        f"{sftp.data}/latest/part-2.csv\n"
    )
    assert (
        node.query(
            f"SELECT DISTINCT _path FROM sftp('{sftp.endpoint}{sftp.data}/2026-02/*/*/*/part-1.csv', {auth})"
        )
        == f"{sftp.data}/2026-02/nested/up/nested/part-1.csv\n"
    )

    # The files of the paths in a filter by `_path` are read without a listing, but only the paths that
    # a listing can give. A wildcard matches `..` as text, while the server resolves it, and it leads out
    # of the directory of the glob.
    two_levels = f"sftp('{sftp.endpoint}{sftp.data}/2026-02/*/*.csv', 'CSVWithNames', 'id UInt32, name String', {auth})"
    assert (
        node.query(
            f"SELECT id FROM {two_levels} WHERE _path = '{sftp.data}/2026-02/nested/part-1.csv'"
        )
        == "40\n"
    )
    assert (
        node.query(
            f"SELECT count() FROM {two_levels} WHERE _path = '{sftp.data}/2026-02/../a.csv'"
        )
        == "0\n"
    )

    # A path in a filter by `_path` that names a directory is not a file of the glob, as the listing does not give it.
    # Only reading a directory by its own path is an error.
    one_level = f"sftp('{sftp.endpoint}{sftp.data}/2026-02/*', 'CSVWithNames', 'id UInt32, name String', {auth})"
    assert (
        node.query(
            f"SELECT id FROM {one_level} WHERE _path IN ('{sftp.data}/2026-02/other.csv', '{sftp.data}/2026-02/nested')"
        )
        == "32\n"
    )
    assert (
        node.query(
            f"SELECT count() FROM {one_level} WHERE _path = '{sftp.data}/2026-02/nested'"
        )
        == "0\n"
    )
    error = node.query_and_get_error(
        f"SELECT count() FROM sftp('{sftp.endpoint}{sftp.data}/2026-02', 'CSVWithNames', 'id UInt32', {auth})"
    )
    assert "is a directory" in error, error

    # With `**` the listing is always done, and the filter is applied to it: a path through a link to a directory
    # names a file, but the listing does not give it.
    recursive = f"sftp('{sftp.endpoint}{sftp.data}/2026-02/**', 'CSVWithNames', 'id UInt32, name String', {auth})"
    assert (
        node.query(
            f"SELECT count() FROM {recursive} WHERE _path = '{sftp.data}/2026-02/nested/up/part-2.csv'"
        )
        == "0\n"
    )
    assert (
        node.query(
            f"SELECT id FROM {recursive} WHERE _path = '{sftp.data}/2026-02/nested/part-1.csv'"
        )
        == "40\n"
    )
    assert (
        node.query(
            f"SELECT count() FROM {recursive} WHERE _path = '{sftp.data}/2026-02/../a.csv'"
        )
        == "0\n"
    )
    assert (
        node.query(
            f"SELECT id FROM {recursive} WHERE _path IN ('{sftp.data}/2026-02/./other.csv', '{sftp.data}/2026-02/other.csv')"
        )
        == "32\n"
    )

    # A symbolic link that leads nowhere is not passed over in silence where a path with wildcards matches it:
    # reading it fails the same way as reading it by its full path does.
    assert (
        node.query(
            f"SELECT _file, id FROM sftp('{sftp.endpoint}{sftp.data}/broken/ok*.csv', 'CSVWithNames', 'id UInt32', {auth})"
        )
        == "ok.csv\t50\n"
    )
    for path in ["broken/*.csv", "broken/dangling.csv"]:
        error = node.query_and_get_error(
            f"SELECT count() FROM sftp('{sftp.endpoint}{sftp.data}/{path}', 'CSVWithNames', 'id UInt32', {auth})"
        )
        assert "FILE_DOESNT_EXIST" in error, error

    assert (
        node.query(
            f"SELECT count() FROM sftp('{sftp.endpoint}{sftp.data}/nothing-*.csv', 'CSV', 'id UInt64', {auth})"
        )
        == "0\n"
    )
    error = node.query_and_get_error(
        f"SELECT count() FROM sftp('{sftp.endpoint}{sftp.data}/nothing.csv', 'CSV', 'id UInt64', {auth})"
    )
    assert "FILE_DOESNT_EXIST" in error


def test_parquet(sftp):
    auth = f"private_key = '{sftp.private_key}', host_key = '{sftp.host_key}'"
    url = f"{sftp.endpoint}{sftp.data}/big.parquet"
    expected = "{}\t{}\t{}\n".format(
        PARQUET_ROWS,
        sum(range(PARQUET_ROWS)),
        sum(len(f"value {i}") for i in range(PARQUET_ROWS)),
    )

    query = "SELECT count(), sum(id), sum(length(s)) FROM {}"
    assert node.query(query.format(f"sftp('{url}', {auth})")) == expected
    assert (
        node.query(
            query.format(f"sftp('{url}', {auth})"),
            settings={"sftp_max_connections": 1, "max_threads": 8},
        )
        == expected
    )
    assert (
        node.query(query.format(f"sftpCluster('cluster_simple', '{url}', {auth})"))
        == expected
    )
    assert (
        node.query(
            f"SELECT s FROM sftp('{url}', {auth}) WHERE id = {PARQUET_ROWS - 1}"
        )
        == f"value {PARQUET_ROWS - 1}\n"
    )


def test_table_engine(sftp):
    node.query("DROP TABLE IF EXISTS sftp_table")
    # The cache is cleared first, so that an entry left by an earlier query cannot stand for the one of `CREATE TABLE`.
    node.query("SYSTEM DROP SCHEMA CACHE FOR SFTP")
    cached = "SELECT count() FROM system.schema_inference_cache WHERE storage = 'SFTP'"
    assert node.query(cached) == "0\n"
    node.query(
        f"CREATE TABLE sftp_table ENGINE = SFTP('{sftp.endpoint}{sftp.data}/a.csv', 'CSVWithNames', password = '{sftp.password}', host_key = '{sftp.host_key}')"
    )
    try:
        # The structure was inferred from the file by `CREATE TABLE`, but it is not cached:
        # an SFTP read stops at the listed size, so a file that grew may be read only partially.
        assert node.query(cached) == "0\n"

        expected = "1\tone\n2\ttwo\n3\tthree\n"
        assert node.query("SELECT * FROM sftp_table ORDER BY id") == expected
        assert node.query(cached) == "0\n"

        # Clearing the cache of the storage is accepted.
        node.query("SYSTEM DROP SCHEMA CACHE FOR SFTP")
        assert node.query(cached) == "0\n"

        create_query = node.query("SHOW CREATE TABLE sftp_table")
        assert "password = \\'[HIDDEN]\\'" in create_query
        assert sftp.password not in create_query

        # The table is loaded from its metadata, where the arguments are as they were written.
        node.query("DETACH TABLE sftp_table")
        node.query("ATTACH TABLE sftp_table")
        assert node.query("SELECT * FROM sftp_table ORDER BY id") == expected

        error = node.query_and_get_error("INSERT INTO sftp_table VALUES (4, 'four')")
        assert "NOT_IMPLEMENTED" in error
    finally:
        node.query("DROP TABLE sftp_table")

    # A table is read by other sessions, so it never connects to a server whose key is not known,
    # whatever the settings of the session that creates it and of the query that reads it are.
    # The table function with the same arguments follows the setting of the query.
    arguments = f"'{sftp.endpoint}{sftp.data}/a.csv', 'CSVWithNames', 'id UInt32, name String', password = '{sftp.password}'"
    engine_arguments = f"'{sftp.endpoint}{sftp.data}/a.csv', 'CSVWithNames', password = '{sftp.password}'"
    lenient = {"sftp_strict_host_key_checking": 0}
    set_known_hosts("")
    node.query("DROP TABLE IF EXISTS sftp_table_unknown_key")
    node.query("DROP TABLE IF EXISTS sftp_table_from_function")
    try:
        node.query(
            f"CREATE TABLE sftp_table_unknown_key (id UInt32, name String) ENGINE = SFTP({engine_arguments})",
            settings=lenient,
        )
        node.query(
            f"CREATE TABLE sftp_table_from_function (id UInt32, name String) AS sftp({arguments})",
            settings=lenient,
        )
        assert (
            node.query(f"SELECT count() FROM sftp({arguments})", settings=lenient)
            == "3\n"
        )
        for table in ("sftp_table_unknown_key", "sftp_table_from_function"):
            for settings in (lenient, {}):
                error = node.query_and_get_error(
                    f"SELECT count() FROM {table}", settings=settings
                )
                assert "is not known" in error
                assert "A table always verifies the host key" in error

        # With the key in the known hosts file, the same tables are read.
        set_known_hosts(f"[{cluster.sftp_host}]:{cluster.sftp_port} {sftp.host_key}\n")
        for table in ("sftp_table_unknown_key", "sftp_table_from_function"):
            assert node.query(f"SELECT count() FROM {table}") == "3\n"
    finally:
        set_known_hosts("")
        node.query("DROP TABLE IF EXISTS sftp_table_unknown_key")
        node.query("DROP TABLE IF EXISTS sftp_table_from_function")
