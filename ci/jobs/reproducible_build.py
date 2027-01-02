"""The nightly check that the build is reproducible: two builds of one commit must give byte-identical binaries.

    reproducible_build.py --variant reference   # in the builder image, like the release build of CI
    reproducible_build.py --variant varied      # on the runner: another distribution, path, time, ...
    reproducible_build.py --variant compare     # compares the fingerprints of the two builds

Both builds are release builds (`arm_release` on ARM, `amd_release` on x86) with the options of the official build of CI,
including PGO and BOLT, and without a compiler cache, so that every object is compiled. The second build differs from the
first in what must not change the binary:
- the Linux distribution: Debian instead of Ubuntu, with the toolchain of the builder image (the compiler, CMake, Rust
  and the profiles, see ci/jobs/scripts/reproducible_build/Dockerfile), so that the C library, the shell, Ninja, Perl,
  Python, Git and GCC are other versions;
- the location of the installation of the compiler, called by the same path (see the Dockerfile);
- the path of the checkout and the depth of the build directory in it;
- the date and the time (shifted by `libfaketime`), the time zone, the locale, the host name, the user and the umask;
- no network.

Each build writes its fingerprint (ci/jobs/scripts/reproducible_build/fingerprint.py) into an artifact: the hashes of the
binaries, of their sections, of the object files and of the generated sources, and the names of the symbols. The
comparison fails if any binary differs, and attaches what differs.
"""

import argparse
import os
import shlex
import shutil
import subprocess

from ci.defs.defs import TEMP_DIR, BuildTypes
from ci.jobs.build_clickhouse import (
    BOLT_PROFILE,
    BUILD_TYPE_TO_CMAKE,
    PGO_PROFILE,
    bolt_command,
    checkout_submodules,
    flavor_cmake_options,
    repo_path_normalized,
)
from praktika.result import Result
from praktika.utils import Shell, Utils

SCRIPTS_DIR = "ci/jobs/scripts/reproducible_build"
WORK_DIR = f"{TEMP_DIR}/reproducible_build"
ARCHIVES = {
    "reference": f"{TEMP_DIR}/reproducible_build_reference.tar",
    "varied": f"{TEMP_DIR}/reproducible_build_varied.tar",
}
BUILDER_IMAGE = "clickhouse/binary-builder"
VARIED_IMAGE = "clickhouse/reproducible-build-varied:local"
# The name of the container of the varied build: the job removes it by this name on timeout, see
# `timeout_shell_cleanup` in ci/workflows/nightly_reproducible_build.py.
VARIED_CONTAINER = "reproducible-build-varied"

# The environment of the second build.
VARIED_SOURCE_DIR = "/home/reproducer/sources/ClickHouse-reproducibility-check"
VARIED_BUILD_DIR = f"{VARIED_SOURCE_DIR}/build"
VARIED_OUTPUT_DIR = f"{VARIED_SOURCE_DIR}/reproducible-build-output"
VARIED_ENVIRONMENT = {
    "TZ": "Pacific/Kiritimati",
    "LANG": "C.UTF-8",
    "LC_ALL": "C.UTF-8",
    # About four years later. The monotonic clock is not shifted, so that timeouts work.
    "LD_PRELOAD": "/usr/local/lib/libfaketimeMT.so.1",
    "FAKETIME": "+1500d",
    "FAKETIME_DONT_FAKE_MONOTONIC": "1",
    # Without the shared memory of `libfaketime`, which a relative shift does not need, and without the lookups of the
    # functions listed in the image (`FAKETIME_IGNORE_SYMBOLS`, see `build_varied`): otherwise `rustc` hangs at startup,
    # see ci/jobs/scripts/reproducible_build/Dockerfile.
    "FAKETIME_DISABLE_SHM": "1",
    # Only the clock is shifted, not the times of files. `libfaketime` shifts the times of files in some functions
    # (`stat`, `statx`) and not in others (`stat64`, `fstatat`), so Cargo would see other times of files than Ninja,
    # Python and Perl. And it does not shift back the times that a program sets on a file, so a time that is read from
    # one file and set on another would be shifted twice: the outputs of the build scripts of the Rust libraries and
    # the headers that CMake copies would look 1500 days newer than the files built from them, and every next run of
    # Cargo or Ninja would build these files again.
    "NO_FAKE_STAT": "1",
}
FAKETIME_IGNORE_SYMBOLS_FILE = "/usr/local/lib/libfaketime-ignore-symbols"
VARIED_UMASK = "0002"


def build_type():
    return BuildTypes.ARM_RELEASE if Utils.is_arm() else BuildTypes.AMD_RELEASE


def cmake_options(source_dir):
    """The cmake options of the official release build of CI, without the compiler cache, the ThinLTO cache, the
    heavy build check and the tracing of the startup symbol order: the order that a trace gives is not deterministic
    (the threads of the server interleave), so it would differ between the two builds.

    The heavy build check (`ENABLE_CHECK_HEAVY_BUILDS`) runs the compiler launcher under `prlimit`. In the build of CI
    the launcher is the client of sccache, and the compiler is started by the server of sccache, outside of the limits.
    Without the compiler cache the limits are on the compiler itself, and `src/Interpreters/Aggregator.cpp` of the release
    build (ThinLTO with debug info) does not fit in them.
    """
    command = BUILD_TYPE_TO_CMAKE[build_type()]
    command += flavor_cmake_options(command, official=True, is_private=False)
    options = []
    for option in shlex.split(command)[1:]:
        if option.startswith("-DCOMPILER_CACHE="):
            option = "-DCOMPILER_CACHE=disabled"
        elif option.startswith("-DENABLE_CHECK_HEAVY_BUILDS="):
            option = "-DENABLE_CHECK_HEAVY_BUILDS=0"
        elif option.startswith("-DENABLE_STARTUP_SYMBOL_ORDER_TRACING="):
            option = "-DENABLE_STARTUP_SYMBOL_ORDER_TRACING=0"
        options.append(option.replace(f"{repo_path_normalized}/", f"{source_dir}/"))
    options.append("-DENABLE_THINLTO_CACHE=0")
    return options


def profile_environment():
    return {
        "PGO_PROFILE": PGO_PROFILE,
        "BOLT_PROFILE": BOLT_PROFILE,
        "BOLT_COMMAND": bolt_command("programs/clickhouse", "programs/clickhouse.bolt"),
    }


def archive(output_dir, variant):
    return Shell.check(
        f"tar -C {shlex.quote(os.path.dirname(output_dir))} -cf {ARCHIVES[variant]} "
        f"--transform 's|^{os.path.basename(output_dir)}|{variant}|' {shlex.quote(os.path.basename(output_dir))}",
        verbose=True,
    )


def build_reference():
    source_dir = Utils.cwd()
    output_dir = f"{WORK_DIR}/reference"
    environment = " ".join(f"{name}={shlex.quote(value)}" for name, value in profile_environment().items())
    command = (
        f"env {environment} bash {SCRIPTS_DIR}/build.sh {shlex.quote(source_dir)} {TEMP_DIR}/build {output_dir} "
        + " ".join(shlex.quote(option) for option in cmake_options(source_dir))
    )
    return Shell.check(command, verbose=True) and archive(output_dir, "reference")


def builder_image(override):
    if override:
        return override
    from praktika.runtime import RunConfig

    tag = RunConfig.from_workflow_data().digest_dockers[BUILDER_IMAGE]
    return f"{BUILDER_IMAGE}:{tag}_{'arm' if Utils.is_arm() else 'amd'}"


def build_varied_image(builder):
    return Shell.check(
        f"docker pull {builder} && docker build -t {VARIED_IMAGE} --build-arg BUILDER={builder} {SCRIPTS_DIR}",
        verbose=True,
        retries=3,
    )


def copy_checkout(destination):
    """A copy of the checkout at another path: hard links, so that it takes no space and no time."""
    source = Utils.cwd()
    shutil.rmtree(destination, ignore_errors=True)
    skipped = os.path.realpath(TEMP_DIR)

    def ignore(directory, names):
        return [name for name in names if os.path.realpath(os.path.join(directory, name)) == skipped]

    shutil.copytree(source, destination, symlinks=True, copy_function=os.link, ignore=ignore)
    return True


def build_varied(checkout_dir):
    output_dir = f"{checkout_dir}/{os.path.basename(VARIED_OUTPUT_DIR)}"
    environment = {**VARIED_ENVIRONMENT, **profile_environment()}
    script = (
        f"umask {VARIED_UMASK}"
        f" && export FAKETIME_IGNORE_SYMBOLS=$(cat {FAKETIME_IGNORE_SYMBOLS_FILE})"
        f" && bash {VARIED_SOURCE_DIR}/{SCRIPTS_DIR}/build.sh {VARIED_SOURCE_DIR} {VARIED_BUILD_DIR} {VARIED_OUTPUT_DIR} "
        + " ".join(shlex.quote(option) for option in cmake_options(VARIED_SOURCE_DIR))
        # The build runs as root: give the files back to the user of the runner, who removes them.
        + f"; status=$?; chown -R {os.getuid()}:{os.getgid()} {VARIED_SOURCE_DIR}; exit $status"
    )
    # A container left by an earlier run of the job on the same runner.
    Shell.check(f"docker rm -f {VARIED_CONTAINER}", verbose=True)
    command = [
        "docker", "run", "--rm",
        f"--name={VARIED_CONTAINER}",
        # The shell of the script is not PID 1, so that SIGTERM forwarded by Docker terminates the build.
        "--init",
        "--network=none",
        "--hostname=reproducibility-check",
        "--user=0:0",
        f"--volume={checkout_dir}:{VARIED_SOURCE_DIR}",
        f"--workdir={VARIED_SOURCE_DIR}",
        *[f"--env={name}={value}" for name, value in environment.items()],
        VARIED_IMAGE,
        "bash", "-c", script,
    ]
    print(shlex.join(command))
    return subprocess.run(command, check=False).returncode == 0 and archive(output_dir, "varied")


def read_lines(path):
    with open(path) as f:
        return f.read().splitlines()


def compare_listings(name, reference, varied, report):
    """Writes the lines that differ between two listings `<hash>  <path>` or `<binary>\t<section>\t<size>\t<hash>`."""
    reference_lines, varied_lines = set(read_lines(reference)), set(read_lines(varied))
    only_reference = sorted(reference_lines - varied_lines)
    only_varied = sorted(varied_lines - reference_lines)
    with open(report, "w") as out:
        out.write(f"{name}: {len(only_reference)} lines only in the reference build, {len(only_varied)} only in the varied build\n")
        for prefix, lines in (("reference", only_reference), ("varied", only_varied)):
            for line in lines:
                out.write(f"{prefix}\t{line}\n")
    return len(only_reference) + len(only_varied)


def compare():
    """Returns the results for the binaries, the files for the report of the job, and the summary of the differences.

    The results and the files are for the job itself, not for a row inside it: the report of the workflow shows only the
    failed rows that have no rows inside, and the files of the job.
    """
    compare_dir = f"{WORK_DIR}/compare"
    shutil.rmtree(compare_dir, ignore_errors=True)
    os.makedirs(compare_dir)
    for path in ARCHIVES.values():
        if not Shell.check(f"tar -C {compare_dir} -xf {path}", verbose=True):
            error = Result(name="Extract the fingerprints", status=Result.Status.ERROR, info=f"Cannot extract {path}")
            return [error], [], ""
    reference_dir, varied_dir = f"{compare_dir}/reference", f"{compare_dir}/varied"
    # The files of a report are uploaded by their names, and the files of the two builds have the same names.
    files = []
    for variant in ARCHIVES:
        files.append(f"{compare_dir}/environment_{variant}.txt")
        shutil.copyfile(f"{compare_dir}/{variant}/environment.txt", files[-1])

    results = []
    reference_hashes = dict(reversed(line.split("  ", 1)) for line in read_lines(f"{reference_dir}/binaries.sha256"))
    varied_hashes = dict(reversed(line.split("  ", 1)) for line in read_lines(f"{varied_dir}/binaries.sha256"))
    for binary, digest in reference_hashes.items():
        same = varied_hashes.get(binary) == digest
        results.append(
            Result(
                name=binary,
                status=Result.Status.OK if same else Result.Status.FAIL,
                info=f"sha256 {digest}" if same else f"sha256 {digest} in the reference build, {varied_hashes.get(binary)} in the varied build",
            )
        )

    if all(result.is_ok() for result in results):
        return results, files, ""

    # What differs, to find the cause.
    summary = []
    for name in ("sections.txt", "objects.sha256", "generated.sha256"):
        report = f"{compare_dir}/differences_{name.split('.')[0]}.txt"
        count = compare_listings(name, f"{reference_dir}/{name}", f"{varied_dir}/{name}", report)
        summary.append(f"{name}: {count} different lines")
        files.append(report)
    for variant_dir in (reference_dir, varied_dir):
        Shell.check(f"zstd -q -d -f {variant_dir}/symbols.txt.zst -o {variant_dir}/symbols.txt")
    report = f"{compare_dir}/differences_symbols.txt"
    count = compare_listings("symbols", f"{reference_dir}/symbols.txt", f"{varied_dir}/symbols.txt", report)
    summary.append(f"symbols: {count} different names")
    Shell.check(f"zstd -q -f -19 {report}")
    files.append(f"{report}.zst")
    return results, files, "The builds are not reproducible. " + "; ".join(summary)


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--variant", required=True, choices=["reference", "varied", "compare"])
    parser.add_argument("--builder-image", default="", help="The builder image for a local run (default: from CI)")
    return parser.parse_args()


def main():
    args = parse_args()
    results, files, info = [], [], ""
    if args.variant == "compare":
        results, files, info = compare()
    else:
        results.append(Result.from_commands_run(name="Checkout Submodules", command=checkout_submodules))
        if args.variant == "reference":
            if results[-1].is_ok():
                results.append(Result.from_commands_run(name="Build", command=build_reference))
        else:
            checkout_dir = f"{WORK_DIR}/another/location/of/the/checkout/ClickHouse"
            if results[-1].is_ok():
                results.append(
                    Result.from_commands_run(
                        name="Build the image of another distribution",
                        command=build_varied_image,
                        command_args=[builder_image(args.builder_image)],
                    )
                )
            if results[-1].is_ok():
                results.append(
                    Result.from_commands_run(
                        name="Copy the checkout to another path", command=copy_checkout, command_args=[checkout_dir]
                    )
                )
            if results[-1].is_ok():
                results.append(
                    Result.from_commands_run(name="Build", command=build_varied, command_args=[checkout_dir])
                )
    Result.create_from(results=results, files=files, info=info).complete_job()


if __name__ == "__main__":
    main()
