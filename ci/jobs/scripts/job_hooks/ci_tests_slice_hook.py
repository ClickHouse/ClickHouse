"""Host-side pre-hook: start `ci_tests.slice`, capped at the job memory limit, for the stateless containers to run in and mount."""

import sys

from ci.praktika.utils import Shell, Utils

# No dash in the name: systemd nests `a-b.slice` under `a.slice`, away from the mount source.
SLICE = "ci_tests.slice"


def main():
    memory_max = Utils.physical_memory() - 2 * 1024**3
    unit = f"[Slice]\nMemoryAccounting=yes\nMemoryMax={memory_max}\nMemorySwapMax=0\n"
    Shell.check(
        f"printf '{unit}' | sudo -n tee /run/systemd/system/{SLICE} >/dev/null"
        f" && sudo -n systemctl daemon-reload && sudo -n systemctl start {SLICE}"
        f" && test -d /sys/fs/cgroup/{SLICE}",
        verbose=True,
        strict=True,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
