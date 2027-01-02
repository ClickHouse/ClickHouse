#!/usr/bin/env python3
import logging
import sys
import time
from pathlib import Path
from typing import Any, Optional

import requests

try:
    # A work around for scripts using this downloading module without required deps
    import get_robot_token as grt  # we need an updated ROBOT_TOKEN
except ImportError:

    class grt:  # type: ignore
        ROBOT_TOKEN = None

        @staticmethod
        def get_best_robot_token() -> str:
            return ""


DOWNLOAD_RETRIES_COUNT = 5
# Cap the exponential backoff so that increasing the number of retries extends
# the total time we keep trying through a transient outage instead of exploding
# the per-attempt sleep.
DOWNLOAD_RETRY_MAX_BACKOFF = 60
# A body of a wrong size that is at most this long is quoted in the error message.
UNEXPECTED_BODY_QUOTE_LIMIT = 1024

logger = logging.getLogger(__name__)


class DownloadException(Exception):
    pass


class APIException(Exception):
    pass


def get_with_retries(
    url: str,
    retries: int = DOWNLOAD_RETRIES_COUNT,
    sleep: int = 3,
    **kwargs: Any,
) -> requests.Response:
    logger.info(
        "Getting URL with %i tries and sleep %i in between: %s", retries, sleep, url
    )
    exc = Exception("A placeholder to satisfy typing and avoid nesting")
    timeout = kwargs.pop("timeout", 30)
    for i in range(retries):
        try:
            response = requests.get(url, timeout=timeout, **kwargs)
            response.raise_for_status()
            return response
        except Exception as e:
            if i + 1 < retries:
                logger.info("Exception '%s' while getting, retry %i", e, i + 1)
                time.sleep(sleep)

            exc = e

    raise exc


def get_gh_api(
    url: str,
    retries: int = DOWNLOAD_RETRIES_COUNT,
    sleep: int = 3,
    **kwargs: Any,
) -> requests.Response:
    """
    Request GH api w/o auth by default, and failover to the get_best_robot_token in case of receiving
    "403 rate limit exceeded" or "404 not found" error
    It sets auth automatically when ROBOT_TOKEN is already set by get_best_robot_token
    """

    def set_auth_header():
        headers = kwargs.get("headers", {})
        if "Authorization" not in headers:
            headers["Authorization"] = f"Bearer {grt.get_best_robot_token()}"
        kwargs["headers"] = headers

    if grt.ROBOT_TOKEN is not None:
        set_auth_header()

    token_is_set = "Authorization" in kwargs.get("headers", {})
    exc = Exception("A placeholder to satisfy typing and avoid nesting")
    try_cnt = 0
    timeout = kwargs.pop("timeout", 30)
    while try_cnt < retries:
        try_cnt += 1
        # A connection error or a read timeout has no status and is transient too
        is_transient = True
        try:
            response = requests.get(url, timeout=timeout, **kwargs)
            response.raise_for_status()
            return response
        except requests.HTTPError as e:
            exc = e
            ratelimit_exceeded = (
                e.response.status_code == 403
                and b"rate limit exceeded"
                # pylint:disable-next=protected-access
                in (e.response._content or b"")
            )
            try_auth = e.response.status_code == 404
            if (ratelimit_exceeded or try_auth) and not token_is_set:
                logger.warning(
                    "Received rate limit exception, setting the auth header and retry"
                )
                set_auth_header()
                token_is_set = True
                try_cnt = 0
                continue
            is_transient = (
                e.response.status_code >= 500 or e.response.status_code == 429
            )
        except Exception as e:
            exc = e

        if try_cnt < retries:
            # Scale the caller's `sleep`: `pr_info.py` passes 0 to retry without a delay
            delay = (
                min(sleep * 2 ** (try_cnt - 1), DOWNLOAD_RETRY_MAX_BACKOFF)
                if is_transient
                else sleep
            )
            logger.info(
                "Exception '%s' while getting, retry %i in %i seconds",
                exc,
                try_cnt,
                delay,
            )
            time.sleep(delay)

    raise APIException(f"Unable to request data from GH API: {url}") from exc


def download_build_with_progress(
    url: str,
    path: Path,
    retries: int = DOWNLOAD_RETRIES_COUNT,
    expected_size: Optional[int] = None,
) -> None:
    """
    Downloads `url` to `path`. If the caller knows the size of the file
    (`expected_size`), a response of any other size is a failed attempt, even when
    it is a complete HTTP 200 response.
    """
    logger.info("Downloading from %s to temp path %s", url, path)
    for i in range(retries):
        try:
            response = get_with_retries(url, retries=1, stream=True)
            total_length = int(response.headers.get("content-length", 0))
            if (
                path.is_file()
                and total_length
                and path.stat().st_size == total_length
                and expected_size in (None, total_length)
            ):
                logger.info(
                    "The file %s already exists and have a proper size %s",
                    path,
                    total_length,
                )
                return

            with open(path, "wb") as f:
                dl = 0
                if total_length == 0:
                    logger.info(
                        "No content-length, will download file without progress"
                    )
                    content = response.content
                    dl = len(content)
                    f.write(content)
                else:
                    logger.info("Content length is %ld bytes", total_length)
                    for data in response.iter_content(chunk_size=4096):
                        dl += len(data)
                        f.write(data)
                        if sys.stdout.isatty():
                            done = int(50 * dl / total_length)
                            percent = int(100 * float(dl) / total_length)
                            eq_str = "=" * done
                            space_str = " " * (50 - done)
                            sys.stdout.write(f"\r[{eq_str}{space_str}] {percent}%")
                            sys.stdout.flush()

            # A truncated response is a transient failure too: without this check a
            # short read produces a corrupt file that only fails much later (e.g. as
            # an opaque `dpkg` error), hiding the real download problem.
            if total_length and dl != total_length:
                raise DownloadException(
                    f"Downloaded {dl} of {total_length} bytes from {url}"
                )
            # A complete response can still be something else than the file: GitHub
            # sometimes answers a release asset URL with HTTP 200 and a body of a few
            # hundred bytes, which used to be saved as the package and failed later
            # as `dpkg-deb: error: ... is not a Debian format archive`.
            if expected_size is not None and dl != expected_size:
                message = f"Downloaded {dl} bytes from {url}, expected {expected_size}"
                if dl <= UNEXPECTED_BODY_QUOTE_LIMIT:
                    message += f"; the response body: {path.read_bytes()!r}"
                raise DownloadException(message)
            break
        except Exception as e:
            if sys.stdout.isatty():
                sys.stdout.write("\n")
            if path.exists():
                path.unlink()

            # A 404 means the artifact genuinely does not exist (e.g. packages were
            # not uploaded for this tag yet). Retrying cannot help, so fail fast with
            # a clear, attributable message instead of burning the whole retry budget.
            status_code = getattr(getattr(e, "response", None), "status_code", None)
            if status_code == 404:
                raise DownloadException(
                    f"Cannot download {url}: the file does not exist (HTTP 404)"
                ) from e

            if i + 1 < retries:
                sleep_time = min(3 * (2**i), DOWNLOAD_RETRY_MAX_BACKOFF)
                logger.warning(
                    "Download attempt %i of %i for %s failed (%s), retrying in %i seconds",
                    i + 1,
                    retries,
                    url,
                    e,
                    sleep_time,
                )
                time.sleep(sleep_time)
            else:
                raise DownloadException(
                    f"Cannot download {url}, all {retries} retries exceeded; "
                    f"last error: {e}"
                ) from e

    if sys.stdout.isatty():
        sys.stdout.write("\n")
    logger.info("Downloading finished")
