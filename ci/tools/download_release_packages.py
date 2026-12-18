#!/usr/bin/env python3

import logging
from pathlib import Path

from build_download_helper import DownloadException, download_build_with_progress
from get_previous_release_tag import (
    ReleaseInfo,
    get_previous_release,
    get_release_by_tag,
    missing_required_packages,
    required_package_prefixes,
)

PACKAGES_DIR = Path("previous_release_package_folder")

# The release packages are a hard prerequisite for the upgrade check: if any of
# them is missing the whole job is wasted on setup. Retry more persistently than
# the generic default to ride out transient GitHub/CDN hiccups (the per-attempt
# backoff is capped, so this extends the total time window rather than the sleep).
RELEASE_PACKAGE_DOWNLOAD_RETRIES = 10

# The ClickHouse package repository serves the same .deb files as the GitHub release.
PACKAGE_REPOSITORY_URL = "https://packages.clickhouse.com/deb/pool/main/c/clickhouse"

# A .deb file is an `ar` archive, which starts with this signature.
DEB_SIGNATURE = b"!<arch>\n"


def check_package(path: Path, source: str) -> None:
    """Raise `DownloadException` if the downloaded file is not a Debian package.

    A source can answer with a successful response that is not the package: GitHub
    has returned 430-431 bytes instead of a package of the release.
    `download_build_with_progress` accepts such a response, because its size matches
    `content-length`, and the job would fail only later, in `dpkg -i`, with
    "is not a Debian format archive". The beginning of the response goes into the
    message, to see what the source has sent.
    """
    with open(path, "rb") as f:
        head = f.read(200)
    if head.startswith(DEB_SIGNATURE):
        return
    size = path.stat().st_size
    path.unlink()
    raise DownloadException(
        f"{source} returned {size} bytes that are not a Debian package, "
        f"starting with {head!r}"
    )


def download_packages(
    release: ReleaseInfo, dest_path: Path = PACKAGES_DIR, debug: bool = False
) -> None:
    dest_path.mkdir(parents=True, exist_ok=True)

    logging.info("Will download %s", release)

    required_prefixes = required_package_prefixes(debug)

    failed = {}
    # Once GitHub fails a package, try the package repository first for the rest.
    github_failed = False
    for pkg, url in release.assets.items():
        if not pkg.endswith("_amd64.deb") or (not debug and "-dbg_" in pkg):
            continue
        pkg_name = dest_path / pkg
        sources = [url, f"{PACKAGE_REPOSITORY_URL}/{pkg}"]
        if github_failed:
            sources.reverse()
        reasons = []
        for source in sources:
            try:
                # Both sources serve the same file, so its size is known in advance.
                download_build_with_progress(
                    source,
                    pkg_name,
                    retries=RELEASE_PACKAGE_DOWNLOAD_RETRIES,
                    expected_size=release.asset_sizes.get(pkg),
                )
                check_package(pkg_name, source)
                break
            except DownloadException as e:
                reasons.append(str(e))
                github_failed = github_failed or source == url
                logging.warning("Failed to download %s from %s: %s", pkg, source, e)
        else:
            failed[pkg] = "; ".join(reasons)
            logging.error("Failed to download %s: %s", pkg, failed[pkg])
            # The job cannot succeed without it, so do not spend time on the rest.
            if pkg.startswith(required_prefixes):
                break

    # A required package can be unusable for two reasons, and both must fail the
    # job loudly with a clear, attributable reason instead of letting a later
    # `install_packages` die with an opaque `dpkg` glob error:
    #   1. it was published but failed to download (recorded in `failed`; the
    #      per-package message distinguishes a genuine 404 from a transient error);
    #   2. it is absent from the release metadata entirely - a partially published
    #      release - so it never even entered the download loop above.
    errors = {
        pkg: reason
        for pkg, reason in failed.items()
        if pkg.startswith(required_prefixes)
    }
    for prefix in missing_required_packages(release.assets, debug):
        errors[prefix] = "not found in the release assets"

    if errors:
        details = "; ".join(f"{pkg}: {reason}" for pkg, reason in errors.items())
        raise DownloadException(
            f"Failed to obtain {len(errors)} required release package(s) "
            f"for {release}: {details}"
        )
    if failed:
        logging.warning(
            "Some non-essential packages failed to download: %s", ", ".join(failed)
        )


def download_last_release(dest_path: Path, debug: bool = False) -> None:
    current_release = get_previous_release(None)
    if current_release is None:
        raise DownloadException("The current release is not found")
    download_packages(current_release, dest_path=dest_path, debug=debug)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    release = get_release_by_tag(input())
    download_packages(release, debug=True)
