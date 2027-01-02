"""Job post hook: post a CIBuddy alert to Slack when the job is not OK.

For scheduled jobs that write no rows to CIDB, so nobody notices when they fail. Post hooks also
run for a job script that was killed, timed out or crashed, and praktika does not propagate their
exit code to the job status.
"""

import sys
from pathlib import Path

from ci.praktika.info import Info
from ci.praktika.result import Result

sys.path.append(str(Path(__file__).resolve().parents[3] / "tools"))


def main():
    info = Info()
    if Result.from_fs(info.job_name).is_ok():
        return
    # `ci_buddy` needs PyGithub: import it only when there is something to post
    from ci_buddy import CIBuddy

    CIBuddy().post_job_error(
        f"{info.workflow_name} failed", job_name=info.job_name, critical=True
    )


if __name__ == "__main__":
    main()
