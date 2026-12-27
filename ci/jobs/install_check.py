import argparse
from pathlib import Path
from typing import Dict, List

from ci.jobs.scripts.docker_image import DockerImage
from ci.praktika.result import Result
from ci.praktika.utils import Shell, Utils

RPM_IMAGE = "clickhouse/install-rpm-test"
DEB_IMAGE = "clickhouse/install-deb-test"
REPO_PATH = Utils.cwd()
TEMP_PATH = Path(f"{REPO_PATH}/ci/tmp/")


def prepare_test_scripts():
    server_test = r"""#!/bin/bash
set -e
trap "bash -ex /packages/preserve_logs.sh" ERR
test_env='TEST_THE_DEFAULT_PARAMETER=15'
echo "$test_env" >> /etc/default/clickhouse
# Note, clickhouse-server service notify systemd only when it is ready to
# accept connections, so we do not need to wait until it will open the port for
# listening manually here.
systemctl restart clickhouse-server
clickhouse-client -q 'SELECT version()'
grep "$test_env" /proc/$(cat /var/run/clickhouse-server/clickhouse-server.pid)/environ"""
    initd_via_systemd_test = r"""#!/bin/bash
set -e
trap "bash -ex /packages/preserve_logs.sh" ERR
test_env='TEST_THE_DEFAULT_PARAMETER=15'
echo "$test_env" >> /etc/default/clickhouse
# Note, this should use systemctl
/etc/init.d/clickhouse-server start
clickhouse-client -q 'SELECT version()'
grep "$test_env" /proc/$(cat /var/run/clickhouse-server/clickhouse-server.pid)/environ"""
    initd_test = r"""#!/bin/bash
set -e
trap "bash -ex /packages/preserve_logs.sh" ERR
test_env='TEST_THE_DEFAULT_PARAMETER=15'
echo "$test_env" >> /etc/default/clickhouse
# Do not use systemd, and hence we need to wait until the server will be ready below.
# The init.d wrapper prints "Server started" once the pid file exists, but the TCP
# listener can take longer to open on a slow CI host; poll for up to 30s. See #86278.
SYSTEMCTL_SKIP_REDIRECT=1 /etc/init.d/clickhouse-server start
for i in {1..30}; do
    clickhouse-client --receive_timeout=5 -q 'SELECT version()' && break || sleep 1
done
clickhouse-client --receive_timeout=5 -q 'SELECT version()'
grep "$test_env" /proc/$(cat /var/run/clickhouse-server/clickhouse-server.pid)/environ"""
    keeper_test = r"""#!/bin/bash
set -e
trap "bash -ex /packages/preserve_logs.sh" ERR
systemctl start clickhouse-keeper
for i in {1..20}; do
    echo wait for clickhouse-keeper to being up
    > /dev/tcp/127.0.0.1/9181 2>/dev/null && break || sleep 1
done
for i in {1..5}; do
    echo wait for clickhouse-keeper to answer on mntr request
    {
        exec 13<>/dev/tcp/127.0.0.1/9181
        echo mntr >&13
        cat <&13 | grep zk_version
    } && break || sleep 1
    exec 13>&-
done
exec 13>&-"""
    binary_test = r"""#!/bin/bash
set -e
trap "bash -ex /packages/preserve_logs.sh" ERR
/packages/clickhouse install
clickhouse-server start --daemon
for i in {1..5}; do
    clickhouse-client --receive_timeout=5 -q 'SELECT version()' && break || sleep 1
done
clickhouse-keeper start --daemon
for i in {1..20}; do
    echo wait for clickhouse-keeper to being up
    > /dev/tcp/127.0.0.1/9181 2>/dev/null && break || sleep 1
done
for i in {1..5}; do
    echo wait for clickhouse-keeper to answer on mntr request
    {
        exec 13<>/dev/tcp/127.0.0.1/9181
        echo mntr >&13
        cat <&13 | grep zk_version
    } && break || sleep 1
    exec 13>&-
done
exec 13>&-"""
    # The packaged binary of the release builds has no `.symtab` and carries the symbols in two
    # sections instead (`SYMBOL_SECTIONS=both`): `.clickhouse.symbols`, which the server reads for
    # its own symbolization, and `.gnu_debugdata` (MiniDebugInfo: an xz-compressed ELF file with
    # `.symtab`), which external tools such as gdb and perf read. Without the debug symbols package
    # they are the only sources of symbol names, so check that `.gnu_debugdata` decompresses into
    # an ELF file with a known symbol, that `.clickhouse.symbols` alone resolves that symbol, and
    # that the server resolves it. The image has no `readelf` and no `xz`, so the section headers
    # are read from the ELF file directly and `clickhouse-local` decompresses the section.
    symbols_test = r"""#!/bin/bash
set -e
trap "bash -ex /packages/preserve_logs.sh" ERR
[ ! -e /usr/lib/debug/usr/bin/clickhouse.debug ]
binary=$(readlink -f /usr/bin/clickhouse)
read_uint() {
    dd if="$binary" bs=1 skip="$1" count="$2" status=none | od -An -v -t "u$2" | tr -d " "
}
# 64-bit little-endian ELF.
[ "$(read_uint 4 1)" = 2 ]
[ "$(read_uint 5 1)" = 1 ]
section_headers=$(read_uint 40 8)
section_header_size=$(read_uint 58 2)
sections=$(read_uint 60 2)
names_section=$(read_uint 62 2)
names_offset=$(read_uint $((section_headers + names_section * section_header_size + 24)) 8)
for ((i = 0; i < sections; ++i)); do
    name=$(read_uint $((section_headers + i * section_header_size)) 4)
    dd if="$binary" bs=1 skip=$((names_offset + name)) count=64 status=none | tr '\0' '\n' | head -n 1
done > /root/sections.txt
grep -qx '.clickhouse.symbols' /root/sections.txt
grep -qx '.gnu_debugdata' /root/sections.txt
# Not `! grep`: a command negated with `!` does not stop a script under `set -e`.
if grep -qx '.symtab' /root/sections.txt; then false; fi
# The file has one line per section header, in the order of the headers.
gnu_debugdata=$(($(grep -nx '.gnu_debugdata' /root/sections.txt | head -n 1 | cut -d: -f1) - 1))
gnu_debugdata_header=$((section_headers + gnu_debugdata * section_header_size))
gnu_debugdata_offset=$(read_uint $((gnu_debugdata_header + 24)) 8)
gnu_debugdata_size=$(read_uint $((gnu_debugdata_header + 32)) 8)
tail -c +$((gnu_debugdata_offset + 1)) "$binary" | head -c "$gnu_debugdata_size" > /root/gnu_debugdata.xz
[ "$(clickhouse-local -q "
    SELECT startsWith(data, unhex('7F454C46')) AND position(data, '_ZN2DB20StorageSystemSymbolsC') > 0
    FROM file('/root/gnu_debugdata.xz', RawBLOB, 'data String')")" = 1 ]
# `SymbolIndex` falls back to `.gnu_debugdata` when it cannot read `.clickhouse.symbols`, so the
# server resolves symbols even with a broken `.clickhouse.symbols`. A copy of the binary with the
# 12-byte xz stream header of `.gnu_debugdata` zeroed cannot fall back and has to find the symbol
# in `.clickhouse.symbols` alone.
cp "$binary" /root/clickhouse
dd if=/dev/zero of=/root/clickhouse bs=1 seek="$gnu_debugdata_offset" count=12 conv=notrunc status=none
compact_resolved=$(/root/clickhouse local -q "
    SELECT count() FROM system.symbols WHERE startsWith(symbol, '_ZN2DB20StorageSystemSymbolsC')") || :
rm -f /root/clickhouse
[ "$compact_resolved" -gt 0 ]
# Both `system.symbols` and `addressToSymbol` have to resolve a known internal symbol.
resolved=$(clickhouse-client -q "
    SELECT count()
    FROM system.symbols
    WHERE symbol LIKE '%StorageSystemSymbols%'
        AND demangle(symbol) LIKE 'DB::StorageSystemSymbols::StorageSystemSymbols(%'
        AND demangle(addressToSymbol(address_begin)) LIKE 'DB::StorageSystemSymbols::StorageSystemSymbols(%'
    SETTINGS allow_introspection_functions = 1")
[ "$resolved" -gt 0 ]
# The work of resolving a name from the section is bounded: repeated lookups come from the cache
# of decoded names, and decoding a name decompresses a small granule, less than 64 KiB on average.
lookup_cost=$(clickhouse-client -q "
    WITH (SELECT groupArray(address_begin) FROM (SELECT address_begin FROM system.symbols ORDER BY sipHash64(address_begin) LIMIT 1000)) AS addresses
    SELECT count() FROM numbers(200000) WHERE NOT ignore(addressToSymbol(addresses[1 + cityHash64(number) % 1000]))
    SETTINGS allow_introspection_functions = 1, max_threads = 1, log_comment = 'symbol_name_lookup_cost'
    FORMAT Null;
    SYSTEM FLUSH LOGS query_log;
    SELECT misses BETWEEN 1 AND 99999 AND bytes <= misses * 65536
    FROM
    (
        SELECT ProfileEvents['SymbolNameCacheMisses'] AS misses, ProfileEvents['SymbolNameDecompressedBytes'] AS bytes
        FROM system.query_log
        WHERE type = 'QueryFinish' AND log_comment = 'symbol_name_lookup_cost'
        ORDER BY event_time_microseconds DESC
        LIMIT 1
    )")
[ "$lookup_cost" = 1 ]"""
    preserve_logs = r"""#!/bin/bash
journalctl -u clickhouse-server > /packages/clickhouse-server.service.log || :
journalctl -u clickhouse-keeper > /packages/clickhouse-keeper.service.log || :
cp /var/log/clickhouse-server/clickhouse-server.* /packages/ || :
# A server that fails before it opens its log, as in the isolation of its filesystem at startup,
# leaves its error only on stderr, which the journal of the container does not keep and `--daemon`
# closes. Run it once more in the foreground as its user to keep the error.
if [ -x /usr/bin/clickhouse-server ] && ! ls /var/log/clickhouse-server/clickhouse-server.log >/dev/null 2>&1; then
    timeout 30 su -s /bin/sh clickhouse -c 'CLICKHOUSE_WATCHDOG_ENABLE=0 /usr/bin/clickhouse-server --config-file=/etc/clickhouse-server/config.xml' \
        > /packages/clickhouse-server.foreground.log 2>&1 < /dev/null || :
fi
cp /var/log/clickhouse-keeper/clickhouse-keeper.* /packages/ || :
chmod a+rw -R /packages
exit 1
"""
    (TEMP_PATH / "server_test.sh").write_text(server_test, encoding="utf-8")
    (TEMP_PATH / "initd_via_systemd_test.sh").write_text(
        initd_via_systemd_test, encoding="utf-8"
    )
    (TEMP_PATH / "initd_test.sh").write_text(initd_test, encoding="utf-8")
    (TEMP_PATH / "keeper_test.sh").write_text(keeper_test, encoding="utf-8")
    (TEMP_PATH / "binary_test.sh").write_text(binary_test, encoding="utf-8")
    (TEMP_PATH / "symbols_test.sh").write_text(symbols_test, encoding="utf-8")
    (TEMP_PATH / "preserve_logs.sh").write_text(preserve_logs, encoding="utf-8")


def test_install_deb(image: DockerImage) -> List[Result]:
    # `clickhouse-common-static-dbg` unpacks to 3.4 GiB and takes around 40 seconds to
    # install - longer than everything else in a test together. `Install server deb`
    # covers it, and the two tests below differ from it only in the way the server is
    # started, so they install the same packages without the debug symbols. The first of
    # them also checks the symbolization without the debug symbols.
    tests = {
        "Install server deb": r"""#!/bin/bash -ex
apt-get install /packages/clickhouse-{server,client,common}*deb -y
# A reinstall invokes `postinst configure` with the previously configured version,
# just like an upgrade. Exercise the packaged script with real systemd state.
[ "$(systemctl is-enabled clickhouse-server)" = enabled ]
systemctl disable clickhouse-server
dpkg -i /packages/clickhouse-server_*.deb
[ "$(systemctl is-enabled clickhouse-server)" = disabled ]
systemctl mask clickhouse-server
dpkg -i /packages/clickhouse-server_*.deb
[ "$(systemctl is-enabled clickhouse-server)" = masked ]
systemctl unmask clickhouse-server
systemctl enable clickhouse-server
dpkg -i /packages/clickhouse-server_*.deb
[ "$(systemctl is-enabled clickhouse-server)" = enabled ]
bash -ex /packages/server_test.sh""",
        "Run server init.d (proxy to systemd)": r"""#!/bin/bash -ex
apt-get install /packages/clickhouse-{server,client,common-static}_*deb -y
bash -ex /packages/initd_via_systemd_test.sh
bash -ex /packages/symbols_test.sh""",
        "Run server init.d": r"""#!/bin/bash -ex
apt-get install /packages/clickhouse-{server,client,common-static}_*deb -y
bash -ex /packages/initd_test.sh""",
        "Install keeper deb": r"""#!/bin/bash -ex
apt-get install /packages/clickhouse-{common-static,keeper}_*deb -y
bash -ex /packages/keeper_test.sh""",
    }
    return test_install(image, tests)


def test_install_rpm(image: DockerImage) -> List[Result]:
    # FIXME: I couldn't find why Type=notify is broken in centos:8
    # systemd just ignores the watchdog completely
    tests = {
        "Install server rpm": r"""#!/bin/bash -ex
yum localinstall --disablerepo=* --allowerasing -y /packages/clickhouse-{server,client,common}*rpm
systemctl is-enabled clickhouse-server
echo CLICKHOUSE_WATCHDOG_ENABLE=0 > /etc/default/clickhouse-server
bash -ex /packages/server_test.sh
# RPM installs the unit under /usr/lib/systemd/system. The init script must
# delegate to it instead of starting a second, daemonized server.
/etc/init.d/clickhouse-server start
/etc/init.d/clickhouse-server status
systemctl stop clickhouse-server
# A stale pid file distinguishes systemctl status from the legacy status command,
# which exits successfully after reading a stale pid.
mkdir -p /run/clickhouse-server
echo "$(( $(cat /proc/sys/kernel/pid_max) + 1 ))" > /run/clickhouse-server/clickhouse-server.pid
! /etc/init.d/clickhouse-server status""",
        "Install keeper rpm": r"""#!/bin/bash -ex
yum localinstall --disablerepo=* --allowerasing -y /packages/clickhouse-{common-static,keeper}-[0-9]*rpm
systemctl is-enabled clickhouse-keeper
bash -ex /packages/keeper_test.sh""",
    }
    return test_install(image, tests)


def test_install_binary(image: DockerImage, name: str) -> List[Result]:
    # By far the most disk hungry test of the job. The self-extracting archive unpacks in
    # place, so `/packages/clickhouse` grows from 1 GiB to 4 GiB, and `clickhouse install`
    # needs as much again: it hard links the binary into `/usr/bin` when it can, but
    # `/packages` is a directory mounted from the host, so the link cannot be made and the
    # binary is copied instead. On top of that, the installer refuses to start unless the
    # whole size of the binary is available, which is why this test runs last - see `main`.
    return test_install(image, {name: r"bash -ex /packages/binary_test.sh"})


def test_install_tgz(image: DockerImage, debug_symbols: bool) -> List[Result]:
    # FIXME: I couldn't find why Type=notify is broken in centos:8
    # systemd just ignores the watchdog completely

    # `doinst.sh` renames the unpacked tree into place, so a package occupies its unpacked
    # size - around 3.7 GiB for `clickhouse-common-static-dbg` - until the tree is removed.
    # These are by far the most disk hungry tests of the job. The debug symbols also take
    # more than a minute to install, and the same tarballs are installed in both images, so
    # unpack them only in the first one - see `main`.
    server_packages = (
        "clickhouse-{common,client,server}*tgz"
        if debug_symbols
        else "clickhouse-{common-static,client,server}-[0-9]*tgz"
    )
    # There is no separate debug symbols package for `clickhouse-keeper` anymore, and
    # `clickhouse-common-static-dbg` is already covered by the server test.
    keeper_packages = "clickhouse-{common-static,keeper}-[0-9]*tgz"
    tests = {
        f"Install server tgz in {image}": r"""#!/bin/bash -ex
[ -f /etc/debian_version ] && CONFIGURE=configure || CONFIGURE=
for pkg in /packages/@PACKAGES@; do
    package=${pkg%-*}
    package=${package##*/}
    tar xf "$pkg"
    "/$package/install/doinst.sh" $CONFIGURE
    rm -rf "/${package:?}"
done
[ -f /etc/yum.conf ] && echo CLICKHOUSE_WATCHDOG_ENABLE=0 > /etc/default/clickhouse-server
bash -ex /packages/server_test.sh""".replace("@PACKAGES@", server_packages),
        f"Install keeper tgz in {image}": r"""#!/bin/bash -ex
[ -f /etc/debian_version ] && CONFIGURE=configure || CONFIGURE=
for pkg in /packages/@PACKAGES@; do
    package=${pkg%-*}
    package=${package##*/}
    tar xf "$pkg"
    "/$package/install/doinst.sh" $CONFIGURE
    rm -rf "/${package:?}"
done
bash -ex /packages/keeper_test.sh""".replace("@PACKAGES@", keeper_packages),
        f"Install tgz over a symlinked config in {image}": r"""#!/bin/bash -ex
# An installation may keep its config elsewhere and link to it from the installed path.
# The installer has to write through such a symlink instead of replacing it.
mkdir -p /etc/clickhouse-client /shared
: > /shared/config.xml
ln -s /shared/config.xml /etc/clickhouse-client/config.xml
for pkg in /packages/clickhouse-client*tgz; do
    package=${pkg%-*}
    package=${package##*/}
    tar xf "$pkg"
    "/$package/install/doinst.sh"
done
[ -L /etc/clickhouse-client/config.xml ]
[ "$(readlink /etc/clickhouse-client/config.xml)" = "/shared/config.xml" ]
[ -s /shared/config.xml ]""",
        f"Install tgz over a hard-linked config in {image}": r"""#!/bin/bash -ex
# An installed file may have other hard links to it, and replacing the destination by a
# rename would leave them pointing at the pre-upgrade contents. The installer has to write
# through such a destination so that every link sees the new contents.
mkdir -p /etc/clickhouse-client /backup
echo "<clickhouse></clickhouse>" > /etc/clickhouse-client/config.xml
ln /etc/clickhouse-client/config.xml /backup/config.xml
inode=$(stat -c %i /etc/clickhouse-client/config.xml)
for pkg in /packages/clickhouse-client*tgz; do
    package=${pkg%-*}
    package=${package##*/}
    tar xf "$pkg"
    "/$package/install/doinst.sh"
done
[ "$(stat -c %i /etc/clickhouse-client/config.xml)" = "$inode" ]
[ "$(stat -c %h /etc/clickhouse-client/config.xml)" = "2" ]
# `cmp`/`diff` are not installed in the minimal images, compare the contents in the shell.
[ "$(cat /etc/clickhouse-client/config.xml)" = "$(cat /backup/config.xml)" ]
[ "$(cat /etc/clickhouse-client/config.xml)" != "<clickhouse></clickhouse>" ]""",
        f"Install tgz over a dangling symlink in {image}": r"""#!/bin/bash -ex
# A symlink whose target does not exist yet has to survive the installation as well: `-e`
# follows the link, so the installer must test for the link itself before testing existence.
# There is no destination inode to write through in this case, so the installed file has to
# get the mode from the package - a `umask`-derived mode would install a binary
# non-executable - and the ownership every installed file has.
mkdir -p /etc/clickhouse-client /shared
ln -s /shared/config.xml /etc/clickhouse-client/config.xml
for pkg in /packages/clickhouse-client*tgz; do
    package=${pkg%-*}
    package=${package##*/}
    tar xf "$pkg"
    mode=$(stat -c %a "/$package/etc/clickhouse-client/config.xml")
    # A restrictive `umask` makes a mode that comes from the installation instead of from the
    # package visible in the assertion below.
    umask 077
    "/$package/install/doinst.sh"
done
[ -L /etc/clickhouse-client/config.xml ]
[ "$(readlink /etc/clickhouse-client/config.xml)" = "/shared/config.xml" ]
[ -s /shared/config.xml ]
[ "$(stat -c %a /shared/config.xml)" = "$mode" ]
[ "$(stat -c %U:%G /shared/config.xml)" = "root:root" ]""",
        f"Install tgz over a chain of dangling symlinks in {image}": r"""#!/bin/bash -ex
# A destination symlink may point at another symlink, and writing through the destination
# followed the whole chain, so the installer has to create only the final referent and keep
# every level of the indirection, not just the first one. The hops here are relative, so that
# a hop resolved against the wrong directory is caught as well.
mkdir -p /etc/clickhouse-client /shared /real
ln -s ../../shared/config.xml /etc/clickhouse-client/config.xml
ln -s ../real/config.xml /shared/config.xml
for pkg in /packages/clickhouse-client*tgz; do
    package=${pkg%-*}
    package=${package##*/}
    tar xf "$pkg"
    mode=$(stat -c %a "/$package/etc/clickhouse-client/config.xml")
    umask 077
    "/$package/install/doinst.sh"
done
[ -L /etc/clickhouse-client/config.xml ]
[ "$(readlink /etc/clickhouse-client/config.xml)" = "../../shared/config.xml" ]
[ -L /shared/config.xml ]
[ "$(readlink /shared/config.xml)" = "../real/config.xml" ]
[ -f /real/config.xml ] && [ ! -L /real/config.xml ]
[ -s /real/config.xml ]
[ "$(stat -c %a /real/config.xml)" = "$mode" ]
[ "$(stat -c %U:%G /real/config.xml)" = "root:root" ]""",
        f"Install tgz over a dangling symlink with a backslash in the target in {image}": r"""#!/bin/bash -ex
# The installer runs under `/bin/sh`, which is `dash` on Debian, and `dash`'s `echo` expands
# backslash escapes: `\t` in a resolved link target would come back as a tab. The resolved
# path has to be returned byte-for-byte, so a target with a backslash lands at the literal
# path instead of failing or landing at a mangled one.
mkdir -p /etc/clickhouse-client '/shared/a\tb'
ln -s '/shared/a\tb/config.xml' /etc/clickhouse-client/config.xml
for pkg in /packages/clickhouse-client*tgz; do
    package=${pkg%-*}
    package=${package##*/}
    tar xf "$pkg"
    mode=$(stat -c %a "/$package/etc/clickhouse-client/config.xml")
    umask 077
    "/$package/install/doinst.sh"
done
[ -L /etc/clickhouse-client/config.xml ]
[ "$(readlink /etc/clickhouse-client/config.xml)" = '/shared/a\tb/config.xml' ]
[ -s '/shared/a\tb/config.xml' ]
[ "$(stat -c %a '/shared/a\tb/config.xml')" = "$mode" ]
[ "$(stat -c %U:%G '/shared/a\tb/config.xml')" = "root:root" ]""",
        f"Install tgz over a symlink into a missing directory in {image}": r"""#!/bin/bash -ex
# A destination pointing into a directory that does not exist is an error the administrator
# has to see: creating that directory would give it the `umask` of the installation and no
# defined ownership, which can leave the installed file unreachable while the installation
# reports success. Writing through the link failed in this case too, so the installer keeps
# failing instead of materializing a half-usable tree.
mkdir -p /etc/clickhouse-client
ln -s /missing/config.xml /etc/clickhouse-client/config.xml
# Not /tmp: the test image boots systemd, which runs `systemd-tmpfiles` with `D /tmp`
# concurrently with this script and can wipe the log between writing and reading it.
for pkg in /packages/clickhouse-client*tgz; do
    package=${pkg%-*}
    package=${package##*/}
    tar xf "$pkg"
    ! "/$package/install/doinst.sh" > /root/install.log 2>&1
done
grep -q "the directory /missing does not exist" /root/install.log
[ ! -e /missing ]
[ -L /etc/clickhouse-client/config.xml ]""",
        f"Install tgz over a symlink loop in {image}": r"""#!/bin/bash -ex
# A chain of symlinks that never reaches a real path cannot be installed. Writing through
# the destination used to fail with `ELOOP`; following the chain has to fail just as
# loudly instead of spinning forever, and it has to leave the links as they were.
mkdir -p /etc/clickhouse-client /shared
ln -s /shared/config.xml /etc/clickhouse-client/config.xml
ln -s /etc/clickhouse-client/config.xml /shared/config.xml
# Not /tmp: the test image boots systemd, which runs `systemd-tmpfiles` with `D /tmp`
# concurrently with this script and can wipe the log between writing and reading it.
for pkg in /packages/clickhouse-client*tgz; do
    package=${pkg%-*}
    package=${package##*/}
    tar xf "$pkg"
    ! "/$package/install/doinst.sh" > /root/install.log 2>&1
done
grep -q "Too many levels of symbolic links" /root/install.log
[ "$(readlink /etc/clickhouse-client/config.xml)" = "/shared/config.xml" ]
[ "$(readlink /shared/config.xml)" = "/etc/clickhouse-client/config.xml" ]""",
    }
    return test_install(image, tests)


def test_install(image: DockerImage, tests: Dict[str, str]) -> List[Result]:
    test_results = []  # type: List[Result]
    for name, command in tests.items():
        # Note, `--rm` is deliberately not used: it reclaims the writable layer of the
        # container asynchronously, while every test writes several gigabytes of
        # installed files there and the next test starts right away. The layer is
        # removed synchronously by `docker rm` below instead.
        run_command = (
            f"docker run --privileged --detach --cap-add=SYS_PTRACE "
            f"--volume={TEMP_PATH}:/packages {image}"
        )
        print(f"Running docker container: [{run_command}]")
        container_id = Shell.get_output(run_command, verbose=True, strict=True)
        # The image boots systemd, whose `systemd-tmpfiles-setup.service` unlinks the dnf lock
        # files (`/usr/lib/tmpfiles.d/dnf.conf`). Wait for the bus first: while it is down
        # `systemctl` cannot reach systemd, so a gate built on it alone silently does nothing.
        Shell.check(
            f"docker exec {container_id} bash -c '"
            f"for _ in $(seq 1 600); do systemctl show -p Version --value >/dev/null 2>&1 "
            f"&& break; sleep 0.1; done; "
            f"systemctl start systemd-tmpfiles-setup.service'",
            verbose=True,
            strict=True,
        )
        test_script_path = TEMP_PATH / "install.sh"
        test_script_path.write_text(command)
        install_command = f"docker exec {container_id} bash -ex /packages/install.sh"
        test_results.append(
            Result.from_commands_run(
                name=name,
                command=install_command,
            )
        )
        # Strict: if the writable layer cannot be reclaimed, the job is about to run out of
        # disk space, and the failure has to surface here rather than in the next test.
        Shell.check(
            f"docker rm --force --volumes {container_id}", verbose=True, strict=True
        )
        # The job runs out of disk space from time to time, and the failure surfaces as
        # an unrelated error in whatever test happens to be running, so keep track of it.
        Shell.check("df -h /", verbose=True)
    return test_results


def free_packages(pattern: str) -> None:
    """Delete the packages that have already been tested.

    The packages are downloaded into one directory, which is mounted into every container,
    and a flavour takes gigabytes there. Nothing reads a package once its own tests are
    done, so drop it to leave room for the tests that follow.
    """
    Shell.check(f"rm -f {TEMP_PATH}/{pattern}", verbose=True)
    Shell.check("df -h /", verbose=True)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
        description="The script to check if the packages are able to install",
    )
    parser.add_argument("--deb", default=True, help=argparse.SUPPRESS)
    parser.add_argument(
        "--no-deb",
        dest="deb",
        action="store_false",
        default=argparse.SUPPRESS,
        help="if set, the deb packages won't be checked",
    )
    parser.add_argument("--rpm", default=True, help=argparse.SUPPRESS)
    parser.add_argument(
        "--no-rpm",
        dest="rpm",
        action="store_false",
        default=argparse.SUPPRESS,
        help="if set, the rpm packages won't be checked",
    )
    parser.add_argument("--tgz", default=True, help=argparse.SUPPRESS)
    parser.add_argument(
        "--no-tgz",
        dest="tgz",
        action="store_false",
        default=argparse.SUPPRESS,
        help="if set, the tgz packages won't be checked",
    )

    return parser.parse_args()


def main():
    stopwatch = Utils.Stopwatch()

    args = parse_args()

    # The same tarballs are installed in both images, so the tgz group needs both of them.
    deb_image = (
        DockerImage.get_docker_image(DEB_IMAGE).pull_image(timeout_s=120)
        if args.deb or args.tgz
        else None
    )
    rpm_image = (
        DockerImage.get_docker_image(RPM_IMAGE).pull_image(timeout_s=120)
        if args.rpm or args.tgz
        else None
    )

    if args.deb or args.rpm:
        Shell.check(
            f"chmod +x {Utils.cwd()}/ci/tmp/clickhouse", verbose=True, strict=True
        )

    prepare_test_scripts()

    test_results = []  # type: List[Result]

    if args.deb:
        print("Test debian")
        test_results.extend(test_install_deb(deb_image))
        free_packages("*.deb")
    if args.rpm:
        print("Test rpm")
        test_results.extend(test_install_rpm(rpm_image))
        free_packages("*.rpm")
    if args.tgz:
        print("Test tgz")
        # The tgz packages are the same on both distributions, so the debug symbols are
        # installed once - the second run only checks that `doinst.sh` works outside of
        # Debian, for which the debug symbols add nothing but two minutes.
        test_results.extend(test_install_tgz(deb_image, debug_symbols=True))
        test_results.extend(test_install_tgz(rpm_image, debug_symbols=False))
        free_packages("*.tgz*")

    # The binary tests need nothing but `/packages/clickhouse`, and they need around 7 GiB
    # of disk for it, more than twice as much as any other test here. The runners hand the
    # job as little as 4 GiB of free space, so run these tests last, once the job's own
    # packages have been deleted.
    print("Test the binary")
    if args.deb:
        test_results.extend(
            test_install_binary(deb_image, "Install clickhouse binary in deb")
        )
    if args.rpm:
        test_results.extend(
            test_install_binary(rpm_image, "Install clickhouse binary in rpm")
        )

    Result.create_from(
        results=test_results,
        stopwatch=stopwatch,
        files=[
            f for f in TEMP_PATH.iterdir() if f.is_file() and f.name.endswith(".log")
        ],
    ).complete_job()


if __name__ == "__main__":
    main()
