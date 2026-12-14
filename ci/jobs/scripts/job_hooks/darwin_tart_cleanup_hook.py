"""Post-hook: stop and delete the `job-ft-*` Tart clones of `tart_fast_test_job.py`, also after a timeout kill."""

from pathlib import Path

from ci.jobs.scripts import darwin_tart

if Path(darwin_tart.tart_bin()).exists():
    for name in darwin_tart.tart_names():
        if name.startswith("job-ft-"):
            darwin_tart.tart("stop", name, check=False)
            darwin_tart.tart("delete", name, check=False)
            (darwin_tart.tart_home() / f"{name}.log").unlink(missing_ok=True)
