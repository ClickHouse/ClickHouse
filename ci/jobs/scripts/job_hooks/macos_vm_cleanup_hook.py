"""Post-hook: stop and delete the `job-ft-*` Tart clones of `vm_fast_test_job.py`, also after a timeout kill."""

from pathlib import Path

from ci.jobs.scripts import macos_vm

if Path(macos_vm.tart_bin()).exists():
    for name in macos_vm.vm_names():
        if name.startswith("job-ft-"):
            macos_vm.tart("stop", name, check=False)
            macos_vm.tart("delete", name, check=False)
            (macos_vm.tart_home() / f"{name}.log").unlink(missing_ok=True)
