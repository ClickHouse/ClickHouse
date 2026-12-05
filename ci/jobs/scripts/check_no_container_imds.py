#!/usr/bin/env python3
"""TEMPORARY TEST PATCH (clickhouse-private#91759).

Fail the job if the EC2 instance-metadata service (IMDS) is reachable from
inside this Docker container. It is injected before every dockerized job command
by `ci/praktika/runner.py` while validating the `pr-test-*` container-IMDS block
(the `DOCKER-USER` iptables DROP added in `runner-init.py`).

A blocked container cannot reach `169.254.169.254`, so the request times out and
this exits 0. If the endpoint answers, the block is not working (or the job runs
on `--network=host`, which shares the host netns and bypasses `DOCKER-USER`) and
this exits 1.

Do not commit; revert together with the injection in `runner.py`.
"""
import sys
import urllib.request

_IMDS = "169.254.169.254"
_TIMEOUT = 3


def main() -> int:
    try:
        token_req = urllib.request.Request(
            f"http://{_IMDS}/latest/api/token",
            method="PUT",
            headers={"X-aws-ec2-metadata-token-ttl-seconds": "60"},
        )
        token = urllib.request.urlopen(token_req, timeout=_TIMEOUT).read().decode()
        creds_req = urllib.request.Request(
            f"http://{_IMDS}/latest/meta-data/iam/security-credentials/",
            headers={"X-aws-ec2-metadata-token": token},
        )
        creds = urllib.request.urlopen(creds_req, timeout=_TIMEOUT).read().decode()
    except Exception as e:  # DROP -> timeout; REJECT/no-route -> connection error
        print(f"[imds-check] OK: IMDS unreachable from container ({type(e).__name__}: {e})")
        return 0
    print(
        "[imds-check] FAIL: IMDS is REACHABLE from inside the container. "
        f"iam/security-credentials/ returned: {creds!r}"
    )
    return 1


if __name__ == "__main__":
    sys.exit(main())
