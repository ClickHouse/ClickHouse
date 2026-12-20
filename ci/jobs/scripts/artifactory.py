import argparse
import time
from pathlib import Path
from shutil import copy2, rmtree
from typing import Optional

from ci.jobs.scripts.buildx import APT_MIRROR_REGION, in_region_apt_mirror
from ci.praktika.utils import MetaClasses, Shell
from ci.jobs.scripts.create_release import (
    PackageDownloader,
    ReleaseContextManager,
    ReleaseInfo,
    ReleaseProgress,
)


class MountPointApp(metaclass=MetaClasses.WithIter):
    S3FS = "s3fs"
    GEESEFS = "geesefs"


class R2MountPoint:
    _TEST_BUCKET_NAME = "repo-test"
    _PROD_BUCKET_NAME = "packages"
    _CACHE_MAX_SIZE_GB = 20
    MOUNT_POINT = str(Path.home() / "mountpoint")
    API_ENDPOINT = "https://d4fd593eebab2e3a58a599400c4cd64d.r2.cloudflarestorage.com"
    LOG_FILE = str(Path.home() / "fuse_mount.log")
    # mod time is not required by reprepro and createrepo - disable to simplify bucket's mount sync (applicable fro rclone)
    NOMODTIME = True
    # enable debug messages in mount log
    DEBUG = True
    # enable cache for mountpoint
    CACHE_ENABLED = False

    def __init__(self, app: str, dry_run: bool) -> None:
        assert app in MountPointApp
        self.app = app
        if dry_run:
            self.bucket_name = self._TEST_BUCKET_NAME
        else:
            self.bucket_name = self._PROD_BUCKET_NAME

        self.aux_mount_options = ""
        if self.app == MountPointApp.S3FS:
            self.cache_dir = str(Path.home() / "s3fs_cache")
            # self.aux_mount_options += "-o nomodtime " if self.NOMODTIME else "" not for s3fs
            self.aux_mount_options += "--debug " if self.DEBUG else ""
            self.aux_mount_options += (
                f"-o use_cache={self.cache_dir} -o cache_size_mb={self._CACHE_MAX_SIZE_GB * 1024} "
                if self.CACHE_ENABLED
                else ""
            )
            if not dry_run:
                self.aux_mount_options += (
                    f"-o passwd_file {Path.home() / '.passwd-s3fs_packages'} "
                )
            # without -o nomultipart there are errors like "Error 5 writing to /home/ubuntu/***.deb: Input/output error"
            self.mount_cmd = (
                f"s3fs {self.bucket_name} {self.MOUNT_POINT} -o url={self.API_ENDPOINT} "
                f"-o use_path_request_style -o umask=0000 -o nomultipart "
                f"-o logfile={self.LOG_FILE} {self.aux_mount_options}"
            )
        elif self.app == MountPointApp.GEESEFS:
            self.cache_dir = str(Path.home() / "geesefs_cache")
            self.aux_mount_options += (
                f" --cache={self.cache_dir} " if self.CACHE_ENABLED else ""
            )
            if not dry_run:
                self.aux_mount_options += f" --shared-config={Path.home() / '.r2_auth'} "
            else:
                self.aux_mount_options += f" --shared-config={Path.home() / '.r2_auth_test'} "
            if self.DEBUG:
                self.aux_mount_options += " --debug_s3 "
            self.mount_cmd = (
                f"geesefs --endpoint={self.API_ENDPOINT} --cheap --memory-limit=1000 "
                f"--gc-interval=100 --max-flushers=10 --max-parallel-parts=1 --max-parallel-copy=10 "
                f"--log-file={self.LOG_FILE} {self.aux_mount_options} {self.bucket_name} {self.MOUNT_POINT}"
            )
        else:
            assert False

    def init(self):
        print(f"Mount bucket [{self.bucket_name}] to [{self.MOUNT_POINT}]")
        _MKDIR_CMD = f"mkdir -p {self.MOUNT_POINT}"
        _MKDIR_FOR_CACHE = f"mkdir -p {self.cache_dir}"
        _UNMOUNT_CMD = (
            f"mount | grep -q {self.MOUNT_POINT} && umount {self.MOUNT_POINT} ||:"
        )

        _TEST_MOUNT_CMD = f"mount | grep -q {self.MOUNT_POINT}"
        Shell.check(_UNMOUNT_CMD, verbose=True)
        Shell.check(_MKDIR_CMD, verbose=True)
        Shell.check(_MKDIR_FOR_CACHE, verbose=True)
        Shell.check(self.mount_cmd, strict=True, verbose=True)
        time.sleep(3)
        Shell.check(_TEST_MOUNT_CMD, strict=True, verbose=True)

    @classmethod
    def teardown(cls):
        Shell.check(f"umount {cls.MOUNT_POINT}", verbose=True)


class RepoCodenames(metaclass=MetaClasses.WithIter):
    LTS = "lts"
    STABLE = "stable"


class DebianArtifactory:
    _TEST_REPO_URL = "https://pub-73dd1910f4284a81a02a67018967e028.r2.dev/deb"
    _PROD_REPO_URL = "https://packages.clickhouse.com/deb"

    def __init__(self, release_info: ReleaseInfo, dry_run: bool):
        self.release_info = release_info
        self.codename = release_info.codename
        self.version = release_info.version
        if dry_run:
            self.repo_url = self._TEST_REPO_URL
        else:
            self.repo_url = self._PROD_REPO_URL
        assert self.codename in RepoCodenames
        self.pd = PackageDownloader(
            release=release_info.release_branch,
            commit_sha=release_info.commit_sha,
            version=release_info.version,
        )

    # Fingerprint of the GPG key used to sign the ClickHouse Debian repository.
    _SIGN_KEY = "8919F6BD2B48D754"
    _KEYRING_PATH = "/etc/apt/keyrings/clickhouse-keyring.gpg"

    def export_packages(self):
        assert self.pd.local_deb_packages_ready(), "BUG: Packages are not downloaded"
        print("Start adding packages")
        paths = [
            self.pd.LOCAL_DIR + "/" + file for file in self.pd.get_deb_packages_files()
        ]
        REPREPRO_CMD_PREFIX = f"reprepro --ignore=unknownfield --basedir {R2MountPoint.MOUNT_POINT}/configs/deb --outdir {R2MountPoint.MOUNT_POINT}/deb --verbose"

        def reprepro(args):
            ok = Shell.check(f"{REPREPRO_CMD_PREFIX} {args} >> /tmp/reprepro.log 2>&1", verbose=True)
            Shell.check("tail -n 100 /tmp/reprepro.log", verbose=True)
            assert ok, f"reprepro failed: [{args[:100]}]"

        # CreateRelease runs are serialized, so a lock here was left by a killed run
        db = Path(R2MountPoint.MOUNT_POINT) / "configs/deb/db"
        lockfile, exporting = db / "lockfile", db / "exporting_version"
        # exporting_version outlives the lock until copy succeeds, so a failed repair is retried
        if lockfile.exists() or exporting.exists():
            left_by = exporting.read_text() if exporting.exists() else "unknown"
            assert left_by == self.version, f"unfinished reprepro export of [{left_by}]: recover that release first"
            print(f"WARNING: repairing the unfinished export, removing reprepro lock [{lockfile}] if present")
            lockfile.unlink(missing_ok=True)
            # A killed run can leave references no package owns, which stop removefilter from deleting files
            reprepro("rereference")
            # The killed run may have registered this version without its files, so includedeb would skip it
            for codename in {self.codename, RepoCodenames.STABLE}:
                reprepro(f"removefilter {codename} 'Version (== {self.version})'")

        exporting.write_text(self.version)
        print("Running export commands:")
        reprepro(f"includedeb {self.codename} {' '.join(paths)}")
        Shell.check("sync")

        codenames_to_check = [self.codename]
        if self.codename == RepoCodenames.LTS:
            packages_with_version = [
                package + "=" + self.version for package in self.pd.get_packages_names()
            ]
            print(
                f"Copy packages from {RepoCodenames.LTS} to {RepoCodenames.STABLE} repository"
            )
            print("Running copy command:")
            reprepro(f"copy {RepoCodenames.STABLE} {RepoCodenames.LTS} {' '.join(packages_with_version)}")
            Shell.check("sync")
            codenames_to_check.append(RepoCodenames.STABLE)
        exporting.unlink()

        # Verify that reprepro signed the InRelease files. An unsigned repo would
        # silently break installation for all clients; catch it here rather than
        # at test time.
        for codename in codenames_to_check:
            inrelease = f"{R2MountPoint.MOUNT_POINT}/deb/dists/{codename}/InRelease"
            Shell.check(
                f"grep -q 'BEGIN PGP SIGNATURE' {inrelease}",
                strict=True,
                verbose=True,
            )

        time.sleep(10)
        Shell.check(f"lsof +D {R2MountPoint.MOUNT_POINT}", verbose=True)

    def _install_rotating_apt_mirrors(self, script):
        mirror = in_region_apt_mirror(APT_MIRROR_REGION)
        for in_region in (True, False):
            repoint = (
                f"sed -i -e 's|http://archive.ubuntu.com|{mirror['apt_archive']}|' "
                f"-e 's|http://security.ubuntu.com|{mirror['apt_security_archive']}|' "
                f"-e 's|http://ports.ubuntu.com|{mirror['apt_ports_archive']}|' "
                "/etc/apt/sources.list.d/ubuntu.sources; "
            )
            cmd = (
                "docker run --rm ubuntu:latest bash -c "
                f'"{repoint if in_region else ""}apt update -y; apt install -y curl gnupg ca-certificates; {script}"'
            )
            print("Running test command:")
            print(f"  {cmd}")
            if Shell.check(cmd, verbose=True):
                return
        raise RuntimeError(f"apt install failed on every mirror: [{script}]")

    def test_packages(self):
        Shell.check("docker pull ubuntu:latest", strict=True, verbose=True)
        print(f"Test packages installation, version [{self.version}]")
        # `apt-key` was removed in Ubuntu 24.04. Use the modern approach:
        # fetch the ASCII-armored key over HTTP (no dirmngr needed) and dearmor it
        # into a dedicated keyring, then reference it with [signed-by=].
        setup_key = (
            f"mkdir -p /etc/apt/keyrings && "
            f"curl -fsSL 'https://keyserver.ubuntu.com/pks/lookup?op=get&search=0x{self._SIGN_KEY}' "
            f"| gpg --dearmor -o {self._KEYRING_PATH}"
        )
        debian_command = (
            f"echo 'deb [signed-by={self._KEYRING_PATH}] {self.repo_url} stable main' | "
            "tee /etc/apt/sources.list.d/clickhouse.list; apt update -y; "
            f"apt-get install -y clickhouse-common-static={self.version} clickhouse-client={self.version}"
        )
        self._install_rotating_apt_mirrors(f"{setup_key}; {debian_command}")
        print("Test packages installation, version [latest]")
        debian_command_2 = (
            f"echo 'deb [signed-by={self._KEYRING_PATH}] {self.repo_url} stable main' | "
            "tee /etc/apt/sources.list.d/clickhouse.list; apt update -y; "
            "apt-get install -y clickhouse-common-static clickhouse-client"
        )
        self._install_rotating_apt_mirrors(f"{setup_key}; {debian_command_2}")
        self.release_info.debian = debian_command
        self.release_info.dump()


def _copy_if_not_exists(src: Path, dst: Path) -> Path:
    if dst.is_dir():
        dst = dst / src.name
    if not dst.exists():
        return copy2(src, dst)  # type: ignore
    if src.stat().st_size == dst.stat().st_size:
        return dst
    return copy2(src, dst)  # type: ignore


class RpmArtifactory:
    _TEST_REPO_URL = (
        "https://pub-73dd1910f4284a81a02a67018967e028.r2.dev/rpm/clickhouse.repo"
    )
    _PROD_REPO_URL = "https://packages.clickhouse.com/rpm/clickhouse.repo"
    _SIGN_KEY = "885E2BDCF96B0B45ABF058453E4AD4719DDE9A38"
    FEDORA_VERSION = 40

    def __init__(self, release_info: ReleaseInfo, dry_run: bool):
        self.release_info = release_info
        self.codename = release_info.codename
        self.version = release_info.version
        if dry_run:
            self.repo_url = self._TEST_REPO_URL
        else:
            self.repo_url = self._PROD_REPO_URL
        assert self.codename in RepoCodenames
        self.pd = PackageDownloader(
            release=release_info.release_branch,
            commit_sha=release_info.commit_sha,
            version=release_info.version,
        )

    def export_packages(self, codename: Optional[str] = None) -> None:
        assert self.pd.local_rpm_packages_ready(), "BUG: Packages are not downloaded"
        codename = codename or self.codename
        print(f"Start adding packages to [{codename}]")
        paths = [
            self.pd.LOCAL_DIR + "/" + file for file in self.pd.get_rpm_packages_files()
        ]

        dest_dir = Path(R2MountPoint.MOUNT_POINT) / "rpm" / codename

        for package in paths:
            _copy_if_not_exists(Path(package), dest_dir)

        # Remove stale temp repodata directory left by a previous interrupted run; createrepo_c
        # refuses to start when it already exists, mistaking it for a concurrent process.
        stale_repodata = dest_dir / ".repodata"
        if stale_repodata.exists():
            print(f"Removing stale temp repodata directory: {stale_repodata}")
            rmtree(stale_repodata)

        # switching between different fuse providers invalidates --update option (apparently some fuse(s) can mess around with mtime)
        #   add --skip-stat to skip mtime check
        commands = (
            f"createrepo_c --local-sqlite --workers=2 --update --skip-stat --verbose {dest_dir} >> /tmp/createrepo_c.log 2>&1",
            f"gpg --sign-with {self._SIGN_KEY} --detach-sign --batch --yes --armor {dest_dir / 'repodata' / 'repomd.xml'}",
        )
        print(f"Exporting RPM packages into [{codename}]")

        for command in commands:
            Shell.check(command, strict=True, verbose=True)

        update_public_key = f"gpg --armor --export {self._SIGN_KEY}"
        pub_key_path = dest_dir / "repodata" / "repomd.xml.key"
        print("Updating repomd.xml.key")
        pub_key_path.write_text(Shell.get_output_or_raise(update_public_key))
        if codename == RepoCodenames.LTS:
            self.export_packages(RepoCodenames.STABLE)
        Shell.check("sync")

    def test_packages(self):
        Shell.check(f"docker pull fedora:{self.FEDORA_VERSION}", strict=True, verbose=True)
        print(f"Test package installation, version [{self.version}]")
        rpm_command = f"dnf config-manager --add-repo={self.repo_url} && dnf makecache && dnf -y install clickhouse-client-{self.version}-1"
        cmd = f'docker run --rm fedora:{self.FEDORA_VERSION} /bin/bash -c "dnf -y install dnf-plugins-core && dnf config-manager --add-repo={self.repo_url} && {rpm_command}"'
        print("Running test command:")
        print(f"  {cmd}")
        assert Shell.check(cmd, verbose=True)
        print("Test package installation, version [latest]")
        rpm_command_2 = f"dnf config-manager --add-repo={self.repo_url} && dnf makecache && dnf -y install clickhouse-client"
        cmd = f'docker run --rm fedora:{self.FEDORA_VERSION} /bin/bash -c "dnf -y install dnf-plugins-core && dnf config-manager --add-repo={self.repo_url} && {rpm_command_2}"'
        print("Running test command:")
        print(f"  {cmd}")
        assert Shell.check(cmd, verbose=True)
        self.release_info.rpm = rpm_command
        self.release_info.dump()


class TgzArtifactory:
    _TEST_REPO_URL = "https://pub-73dd1910f4284a81a02a67018967e028.r2.dev/tgz"
    _PROD_REPO_URL = "https://packages.clickhouse.com/tgz"

    def __init__(self, release_info: ReleaseInfo, dry_run: bool):
        self.release_info = release_info
        self.codename = release_info.codename
        self.version = release_info.version
        if dry_run:
            self.repo_url = self._TEST_REPO_URL
        else:
            self.repo_url = self._PROD_REPO_URL
        assert self.codename in RepoCodenames
        self.pd = PackageDownloader(
            release=release_info.release_branch,
            commit_sha=release_info.commit_sha,
            version=release_info.version,
        )

    def export_packages(self, codename: Optional[str] = None) -> None:
        assert self.pd.local_tgz_packages_ready(), "BUG: Packages are not downloaded"
        codename = codename or self.codename

        paths = [
            self.pd.LOCAL_DIR + "/" + file for file in self.pd.get_tgz_packages_files()
        ]

        dest_dir = Path(R2MountPoint.MOUNT_POINT) / "tgz" / codename

        print(f"Exporting TGZ packages into [{codename}]")

        for package in paths:
            _copy_if_not_exists(Path(package), dest_dir)

        if codename == RepoCodenames.LTS:
            self.export_packages(RepoCodenames.STABLE)
        Shell.check("sync")

    def test_packages(self):
        tgz_file = "/tmp/tmp.tgz"
        tgz_sha_file = "/tmp/tmp.tgz.sha512"
        cmd = f"curl -o {tgz_file} -f0 {self.repo_url}/stable/clickhouse-client-{self.version}-arm64.tgz"
        Shell.check(
            cmd,
            strict=True,
            verbose=True,
        )
        Shell.check(
            f"curl -o {tgz_sha_file} -f0 {self.repo_url}/stable/clickhouse-client-{self.version}-arm64.tgz.sha512",
            strict=True,
            verbose=True,
        )
        expected_checksum = Shell.get_output_or_raise(f"cut -d ' ' -f 1 {tgz_sha_file}")
        actual_checksum = Shell.get_output_or_raise(
            f"sha512sum {tgz_file} | cut -d ' ' -f 1"
        )
        assert (
            expected_checksum == actual_checksum
        ), f"[{actual_checksum} != {expected_checksum}]"
        Shell.check("rm /tmp/tmp.tgz*", verbose=True)
        self.release_info.tgz = cmd
        self.release_info.dump()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
        description="Adds release packages to the repository",
    )
    parser.add_argument(
        "--export-debian",
        action="store_true",
        help="Export debian packages to repository",
    )
    parser.add_argument(
        "--export-rpm",
        action="store_true",
        help="Export rpm packages to repository",
    )
    parser.add_argument(
        "--export-tgz",
        action="store_true",
        help="Export tgz packages to repository",
    )
    parser.add_argument(
        "--test-debian",
        action="store_true",
        help="Test debian packages installation",
    )
    parser.add_argument(
        "--test-rpm",
        action="store_true",
        help="Test rpm packages installation",
    )
    parser.add_argument(
        "--test-tgz",
        action="store_true",
        help="Test tgz packages installation",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Dry run mode",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()

    """
    S3FS - very slow with a big repo
    RCLONE - fuse had many different errors with r2 remote and completely removed
    GEESEFS ?
    """
    mp = R2MountPoint(MountPointApp.GEESEFS, dry_run=args.dry_run)
    if args.export_debian:
        with ReleaseContextManager(
            release_progress=ReleaseProgress.EXPORT_DEB
        ) as release_info:
            mp.init()
            DebianArtifactory(release_info, dry_run=args.dry_run).export_packages()
            mp.teardown()
    if args.export_rpm:
        with ReleaseContextManager(
            release_progress=ReleaseProgress.EXPORT_RPM
        ) as release_info:
            mp.init()
            RpmArtifactory(release_info, dry_run=args.dry_run).export_packages()
            mp.teardown()
    if args.export_tgz:
        with ReleaseContextManager(
            release_progress=ReleaseProgress.EXPORT_TGZ
        ) as release_info:
            mp.init()
            TgzArtifactory(release_info, dry_run=args.dry_run).export_packages()
            mp.teardown()
    if args.test_debian:
        with ReleaseContextManager(
            release_progress=ReleaseProgress.TEST_DEB
        ) as release_info:
            DebianArtifactory(release_info, dry_run=args.dry_run).test_packages()
    if args.test_tgz:
        with ReleaseContextManager(
            release_progress=ReleaseProgress.TEST_TGZ
        ) as release_info:
            TgzArtifactory(release_info, dry_run=args.dry_run).test_packages()
    if args.test_rpm:
        with ReleaseContextManager(
            release_progress=ReleaseProgress.TEST_RPM
        ) as release_info:
            RpmArtifactory(release_info, dry_run=args.dry_run).test_packages()
