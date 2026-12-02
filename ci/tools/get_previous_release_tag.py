#!/usr/bin/env python3

import logging
import re
import time
from typing import Dict, Iterable, List, Optional, Tuple

from build_download_helper import get_gh_api
from git_helper import TAG_REGEXP
from ci.jobs.scripts.clickhouse_version import (
    ClickHouseVersion,
    get_version_from_string,
    get_version_from_tag,
)

CLICKHOUSE_TAGS_URL = "https://api.github.com/repos/ClickHouse/ClickHouse/releases"
RELEASES_PER_PAGE = 100
# A degraded GitHub API can answer HTTP 200 with a short page, and its edge caches each
# answer for `s-maxage=60` seconds.
RELEASES_FIRST_PAGE_ATTEMPTS = 4
RELEASES_FIRST_PAGE_RETRY_SLEEP = 60

# Packages that the upgrade check actually installs (see `install_packages` in
# `tests/docker_scripts/stress_tests.lib`). Only these are essential; a hiccup
# while downloading any of the other assets (e.g. `clickhouse-keeper`) must not
# fail the job.
REQUIRED_PACKAGE_PREFIXES = (
    "clickhouse-common-static_",
    "clickhouse-common-static-dbg_",
    "clickhouse-server_",
    "clickhouse-client_",
)

logger = logging.getLogger(__name__)


class ReleaseNotFoundException(Exception):
    pass


class ReleaseInfo:
    def __init__(
        self,
        release_tag: str,
        assets: Dict[str, str],
        asset_sizes: Optional[Dict[str, int]] = None,
    ):
        self.version = get_version_from_tag(release_tag)
        self.type = self.version.description
        self.assets = assets
        # The size of every asset in bytes, as the release metadata reports it.
        self.asset_sizes = asset_sizes or {}

    def __str__(self):
        return self.version.describe

    def __repr__(self):
        return f"ReleaseInfo: {self.version.describe}"


def release_info_from_api(release: dict) -> ReleaseInfo:
    uploaded = [a for a in release["assets"] if a["state"] == "uploaded"]
    return ReleaseInfo(
        release["tag_name"],
        {a["name"]: a["browser_download_url"] for a in uploaded},
        {a["name"]: a["size"] for a in uploaded},
    )


def required_package_prefixes(debug: bool) -> Tuple[str, ...]:
    # The debug-symbols package is only downloaded (and installed) in debug mode.
    return tuple(
        prefix for prefix in REQUIRED_PACKAGE_PREFIXES if debug or "-dbg_" not in prefix
    )


def missing_required_packages(assets: Iterable[str], debug: bool) -> List[str]:
    names = list(assets)
    return [
        prefix
        for prefix in required_package_prefixes(debug)
        if not any(n.startswith(prefix) and n.endswith("_amd64.deb") for n in names)
    ]


def find_previous_release(
    server_version: Optional[ClickHouseVersion], releases: List[ReleaseInfo]
) -> Tuple[bool, Optional[ReleaseInfo]]:
    releases.sort(key=lambda x: x.version, reverse=True)

    if not releases:
        return False, None

    if server_version is None:
        return True, releases[0]

    for release in releases:
        if release.version < server_version:
            # A tag exists for a short period before its packages are uploaded.
            # The upgrade check installs the debug-symbols package as well.
            missing = missing_required_packages(release.assets, debug=True)
            if not missing:
                return True, release

            logger.warning(
                "Skipping v%s-%s: required packages not uploaded yet: %s",
                release.version,
                release.type,
                ", ".join(missing),
            )

    return False, None


def _get_first_page_of_releases() -> list:
    for attempt in range(1, RELEASES_FIRST_PAGE_ATTEMPTS + 1):
        response = get_gh_api(
            CLICKHOUSE_TAGS_URL,
            params={"page": 1, "per_page": RELEASES_PER_PAGE},
            timeout=10,
        )
        if not response.ok:
            logger.error(
                "Cannot load the list of tags from github: %s", response.reason
            )
            response.raise_for_status()

        releases = response.json()
        # The first page carries the newest releases, so a page shorter than requested
        # is a degraded response rather than the end of the feed.
        if len(releases) >= RELEASES_PER_PAGE:
            return releases

        if attempt < RELEASES_FIRST_PAGE_ATTEMPTS:
            logger.warning(
                "The first page of %s returned %d releases, expected %d; "
                "retrying in %d s (attempt %d/%d)",
                CLICKHOUSE_TAGS_URL,
                len(releases),
                RELEASES_PER_PAGE,
                RELEASES_FIRST_PAGE_RETRY_SLEEP,
                attempt,
                RELEASES_FIRST_PAGE_ATTEMPTS,
            )
            time.sleep(RELEASES_FIRST_PAGE_RETRY_SLEEP)

    raise ReleaseNotFoundException(
        f"The first page of {CLICKHOUSE_TAGS_URL} returned {len(releases)} "
        f"releases, expected {RELEASES_PER_PAGE}, after "
        f"{RELEASES_FIRST_PAGE_ATTEMPTS} attempts"
    )


def get_previous_release(
    server_version: Optional[ClickHouseVersion],
) -> Optional[ReleaseInfo]:
    releases = _get_first_page_of_releases()

    release_infos = []  # type: List[ReleaseInfo]
    for r in releases:
        if re.match(TAG_REGEXP, r["tag_name"]):
            release_infos.append(release_info_from_api(r))

    found, previous_release = find_previous_release(server_version, release_infos)
    if not found:
        raise ReleaseNotFoundException(
            f"Cannot find a release older than {server_version} among the "
            f"{len(release_infos)} most recent releases "
            f"(newest: {release_infos[0] if release_infos else 'none'}, "
            f"oldest: {release_infos[-1] if release_infos else 'none'})"
        )

    # Only releases the page itself sorts below the answer show that the page reaches
    # past it; without any, an even newer eligible release could sit off the page.
    older_on_page = [r for r in release_infos if r.version < previous_release.version]
    if not older_on_page:
        raise ReleaseNotFoundException(
            f"Resolved {previous_release} as the release before {server_version}, but "
            f"it is the oldest of the {len(release_infos)} releases on the first page "
            f"of {CLICKHOUSE_TAGS_URL}, which cannot show that no newer one precedes it"
        )

    return previous_release


def get_release_by_tag(tag: str) -> ReleaseInfo:
    response = get_gh_api(f"{CLICKHOUSE_TAGS_URL}/tags/{tag}", timeout=10)
    return release_info_from_api(response.json())


def main():
    logging.basicConfig(level=logging.INFO)
    version_string = input()
    version_string = version_string.split("+", maxsplit=1)[0]
    try:
        server_version = get_version_from_string(version_string)
    except ValueError:
        server_version = get_version_from_tag(version_string)
    print(get_previous_release(server_version))


if __name__ == "__main__":
    main()
