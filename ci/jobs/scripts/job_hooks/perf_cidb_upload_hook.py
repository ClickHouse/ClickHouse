#!/usr/bin/env python3
"""Post-hook: insert the performance shard's results into CIDB on the host.

The job container has no AWS access to resolve the CIDB write secret; the host
does. The job built the upload TSVs and wrote a manifest (`prepare_cidb_uploads`),
and this hook, running on the host after the job, replays it into CIDB. The
dashboard gate judged the shard from the measurements the job sent it directly, so
these uploads no longer gate the shard - they populate the dashboard history and
the CIDB record. A failed upload is reported as a failed post-hook (it does not
fail the job: praktika does not propagate a post-hook's exit code to the job
status)."""

import sys

from ci.jobs.performance_tests import run_cidb_uploads_from_manifest
from ci.praktika.info import Info


def main():
    if Info().is_local_run:
        print("Local run - CIDB uploads are skipped")
        return 0
    failures = run_cidb_uploads_from_manifest()
    if failures:
        print("ERROR: some CIDB uploads failed:")
        for table, error in failures:
            print(f"  [{table}]: {error}")
        return 1
    print("CIDB uploads done")
    return 0


if __name__ == "__main__":
    sys.exit(main())
