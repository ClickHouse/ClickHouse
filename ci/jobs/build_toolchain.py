import argparse
import glob
import os
import platform
import re
import shutil

from ci.praktika.result import Result
from ci.praktika.utils import MetaClasses, Shell, Utils

TEMP = "/tmp"

LLVM_VERSION = "23"

# The compiler and the linker are built from ClickHouse's fork of LLVM: the release branch of LLVM
# with the changes that are not in a release of LLVM, in the branch `ClickHouse/toolchain-23.x`:
# - the crash of the `MergeFunctions` pass with `-mergefunc-use-aliases`
#   (https://github.com/ClickHouse/ClickHouse/issues/137457);
# - the wrong result of `MemoryDependenceAnalysis` for a load with `!invariant.group`: with
#   `-fstrict-vtable-pointers`, the second iteration of a loop that creates an object with
#   a vtable in every iteration was deleted as unreachable
#   (https://github.com/llvm/llvm-project/issues/247718);
# - the false report of MemorySanitizer for `ptrtoaddr`: LLVM 23.1 checks the shadow of its operand
#   instead of propagating it, so it reported the copy of an empty `std::optional`
#   (https://github.com/ClickHouse/ClickHouse/issues/138230);
# - the options `--lto-native-objects-out` and `--lto-native-objects-in` of lld, with which the
#   second link of `clickhouse` takes the native objects of LTO from the first one
#   (`utils/startup-symbol-order/link.py`, https://github.com/ClickHouse/ClickHouse/issues/142276).
#
# The commit is pinned instead of taking the tip of the branch: this job is cached by the digest
# of this file, so the toolchain is rebuilt when `LLVM_COMMIT` changes, and only then.
LLVM_REPO = "https://github.com/ClickHouse/llvm-project.git"
LLVM_COMMIT = "58f48c50553bf375992e6c0ad5850706d026776d"
LLVM_SOURCE_DIR = f"{TEMP}/llvm-project"
NINJA_SOURCE_DIR = f"{TEMP}/ninja-src"
NINJA_BUILD_DIR = f"{TEMP}/ninja-build"
NINJA_LOG_SHARE_DIR = "share/clickhouse-build"
JEMALLOC_VERSION = "5.4.0"
JEMALLOC_URL = "https://github.com/jemalloc/jemalloc/releases/download/5.4.0/jemalloc-5.4.0.tar.bz2"
JEMALLOC_SHA256 = "200776fac271093e7c2f21edd6d62657ecd2be578d9328633f2a86bfa6ef4f1d"
JEMALLOC_SOURCE_DIR = f"{TEMP}/jemalloc-{JEMALLOC_VERSION}"
JEMALLOC_LIBRARY = f"{JEMALLOC_SOURCE_DIR}/lib/libjemalloc_pic.a"

# The toolchain executables are linked statically against musl, so that they run on any Linux
# regardless of its libc. They are static position-independent executables (`-static-pie`), which
# keeps ASLR and a read-only `PT_GNU_RELRO`: musl's `rcrt1.o` relocates the executable at startup
# and then protects that segment. Their dependencies (the C++ runtime, compiler-rt, zlib, zstd) are built
# against musl into a sysroot of their own. musl is ClickHouse's patched fork. The commit is pinned,
# as for LLVM. It is the last one of the branch `ClickHouse/v1.2.6` that has the locale support and
# the functions that the code of ClickHouse must not call (https://github.com/ClickHouse/musl/pull/31
# removed them): the compiler, the linker and Ninja are ordinary programs that need `getopt_long`,
# `localeconv`, `mbrtowc` and others.
MUSL_REPO = "https://github.com/ClickHouse/musl.git"
MUSL_COMMIT = "b107d563dda6fb743b0f57856909566eca7e9c16"
MUSL_SOURCE_DIR = f"{TEMP}/musl"
MUSL_BUILD_DIR = f"{TEMP}/musl-build"
ZLIB_VERSION = "1.3.2"
ZLIB_URL = f"https://github.com/madler/zlib/releases/download/v{ZLIB_VERSION}/zlib-{ZLIB_VERSION}.tar.gz"
ZLIB_SHA256 = "bb329a0a2cd0274d05519d61c667c062e06990d72e125ee2dfa8de64f0119d16"
ZSTD_VERSION = "1.6.0"
ZSTD_URL = f"https://github.com/facebook/zstd/releases/download/v{ZSTD_VERSION}/zstd-{ZSTD_VERSION}.tar.gz"
ZSTD_SHA256 = "2ba599ae2a257976278e7e71e998433a387bfd18aa7b78678229fd5d84f5e9b8"
MUSL_SYSROOT = f"{TEMP}/musl-sysroot"
# A copy of the distro clang's resource directory (its headers) where compiler-rt for the musl
# target is installed, passed with `-resource-dir` instead of writing into the distro package.
MUSL_RESOURCE_DIR = f"{TEMP}/musl-clang-resource"
MUSL_COMPILER_RT_BUILD_DIR = f"{TEMP}/musl-compiler-rt"
MUSL_CXX_RUNTIMES_BUILD_DIR = f"{TEMP}/musl-cxx-runtimes"
# musl's default thread stack is 128 KiB, too small for LLVM's recursive code on lld's and
# ThinLTO's worker threads. musl takes the default from `PT_GNU_STACK`, which this sets.
MUSL_THREAD_STACK_SIZE = 8 * 1024 * 1024
STAGE1_BUILD_DIR = f"{TEMP}/toolchain-stage1"
STAGE1_INSTALL_DIR = f"{TEMP}/toolchain-stage1-install"
STAGE2_BUILD_DIR = f"{TEMP}/toolchain-stage2"
STAGE2_INSTALL_DIR = f"{TEMP}/toolchain-stage2-install"
CH_PROFILE_BUILD_DIR = f"{TEMP}/toolchain-ch-profile"
CH_BOLT_BUILD_DIR = f"{TEMP}/toolchain-ch-bolt"
PROFDATA_PATH = f"{TEMP}/clang.profdata"
BOLT_PROFILES_DIR = f"{TEMP}/bolt-profiles"
BOLT_FDATA_PATH = f"{TEMP}/bolt.fdata"
CH_LLD_PROFILE_BUILD_DIR = f"{TEMP}/toolchain-ch-lld-profile"
CH_LLD_BOLT_BUILD_DIR = f"{TEMP}/toolchain-ch-lld-bolt"
LLD_PGO_LINKER_DIR = f"{TEMP}/lld-pgo-training"
LLD_PROFRAW_DIR = f"{TEMP}/lld-profiles"
LLD_PROFDATA_PATH = f"{TEMP}/lld.profdata"
LLD_BOLT_INSTRUMENTED_DIR = f"{TEMP}/lld-bolt-instrumented"
LLD_BOLT_PROFILES_DIR = f"{TEMP}/bolt-profiles-lld"
LLD_BOLT_FDATA_PATH = f"{TEMP}/bolt-lld.fdata"

REPO_PATH = "/ClickHouse"

OUTPUT_DIR = f"{Utils.cwd()}/ci/tmp"

# BOLT profile collection is time-limited to avoid filling disk with fdata files
# (~15 MB per clang process). It runs at full parallelism: the limit is on the
# number of profiles, so idle cores would only stretch the same work out in time.
# Four jobs for 20 minutes collected ~1600 profiles on amd64; 150 seconds at full
# parallelism collected 755 on amd64 and 1248 on aarch64, so this collects about as many.
BOLT_PROFILE_TIMEOUT = 300

# lld is trained (PGO and BOLT) on the ThinLTO links of two small host tools of a ThinLTO ClickHouse build,
# each linked twice: with an empty ThinLTO cache and with the cache that the first link filled (ClickHouse
# passes `--thinlto-cache-dir`), as in the builds of pull requests, which restore the cache of master.
# The PGO training also relinks the non-LTO `clickhouse` of the profile collection build, the link that
# most CI builds do.
LLD_TRAINING_TARGETS = "protoc grpc_cpp_plugin"
# A training build takes about 5 minutes; a stalled link must not hold the job until its timeout.
LLD_TRAINING_TIMEOUT = 1800
# The PGO training compiles with the distro clang and links with the lld of the fork. lld rebuilds the
# symbol table of every bitcode file whose producer differs from its own, a slow path that CI, which
# compiles and links with one toolchain, never takes. Both read the producer from this variable.
LLD_TRAINING_PRODUCER = "clickhouse-lld-training"
# Minimum shares of lld that its profiles must cover, so that a training that silently stopped linking
# fails the job instead of shipping an untrained lld. At the time of writing, the BOLT profile covered 17.6%
# of the functions of lld (aarch64), and a broken training that passed the wrong arguments covered 1.3%.
LLD_BOLT_MIN_PROFILED_PERCENT = 5.0
# Functions of `lld::elf` with a nonzero count in the PGO profile. The profile has ~920 of them, for all targets and
# ELF classes; the ThinLTO training links alone run 215 (x86_64) and 228 (aarch64).
LLD_PGO_MIN_ELF_FUNCTIONS = 150

# The profile runtime of the instrumented clang merges the profile of each process into a pool of files,
# each under a lock (`%Nm`, at most 9 files per pattern). The default pool of 4 files kept the profile
# collection build at a few percent of CPU, its compilers waiting for the locks, so the compilers write
# to PGO_PROFILE_POOLS patterns of 9 files each instead.
PGO_PROFILE_POOLS = 8
PGO_PROFILE_LAUNCHER = f"{TEMP}/pgo-profile-launcher.sh"

# A C++ program with exceptions across threads: it exercises libc++, libc++abi, libunwind and the thread stack size.
MUSL_TEST_PROGRAM = (
    "#include <cstdio>\n"
    "#include <stdexcept>\n"
    "#include <thread>\n"
    "int main()\n"
    "{\n"
    "    int status = 1;\n"
    "    std::thread thread([&]\n"
    "    {\n"
    "        try { throw std::runtime_error(\"test\"); }\n"
    "        catch (const std::exception &) { status = 0; }\n"
    "    });\n"
    "    thread.join();\n"
    "    std::puts(\"OK\");\n"
    "    return status;\n"
    "}\n"
)

# Flags of the BOLT optimization of clang and lld; they match upstream perf-helper.py bolt_optimize,
# except `-use-gnu-stack`: it reuses the `PT_GNU_STACK` header for the new segment, and musl takes
# the default thread stack size from that header when `RLIMIT_STACK` is unlimited.
BOLT_OPTIMIZE_FLAGS = (
    "-reorder-blocks=ext-tsp -reorder-functions=cdsort -split-functions"
    " -split-all-cold -split-eh -dyno-stats"
)

# LLVM projects for the final toolchain (note: "all" doesn't work with cmake).
# `bolt` is needed by the BOLT stage of this job and by the ClickHouse BOLT builds.
STAGE2_LLVM_PROJECTS = "clang;clang-tools-extra;lld;bolt"

# Backends of the final toolchain: the architectures ClickHouse is built for
# (Linux, FreeBSD and Darwin targets). Emscripten ships its own LLVM for wasm.
STAGE2_LLVM_TARGETS = "X86;AArch64;PowerPC;SystemZ;RISCV;LoongArch"

# What the toolchain archive contains, i.e. what gets built and installed in stage 2.
# Everything that CI invokes from the toolchain must be listed here: ClickHouse's CMake
# looks up `ld.lld`, `llvm-ar` and the other binutils in the compiler's directory first, and
# `/usr/local/bin` precedes the distro LLVM on `PATH`, so `llvm-profdata`, `llvm-cov` and
# `llvm-bolt` must match the compiler's profile formats. `clang-tidy` is added on aarch64,
# the only architecture where CI runs it.
STAGE2_DISTRIBUTION_COMPONENTS = [
    "clang",
    "clang-resource-headers",
    "lld",
    "builtins",
    "runtimes",
    "bolt",
    "llvm-ar",
    "llvm-ranlib",
    "llvm-objcopy",
    "llvm-strip",
    "llvm-install-name-tool",
    "llvm-nm",
    "llvm-profdata",
    "llvm-cov",
    "llvm-symbolizer",
    "llvm-addr2line",
    "llvm-cxxfilt",
    "llvm-objdump",
    "llvm-readobj",
    "llvm-readelf",
    "llvm-dwarfdump",
    "llvm-dwp",
    "llvm-size",
    "llvm-strings",
]

# Cross-target triples for compiler-rt builtins. Builtins are freestanding C code
# (no sysroot needed), built via LLVM_BUILTIN_TARGETS so the toolchain is
# self-contained for all ClickHouse cross-compilation targets.
# Must match the architectures supported in contrib/compiler-rt-cmake/CMakeLists.txt.
CROSS_BUILTIN_TARGETS = [
    ("x86_64-unknown-linux-gnu", "Linux"),
    ("aarch64-unknown-linux-gnu", "Linux"),
    ("s390x-unknown-linux-gnu", "Linux"),
    ("powerpc64le-unknown-linux-gnu", "Linux"),
    ("riscv64-unknown-linux-gnu", "Linux"),
    ("loongarch64-unknown-linux-gnu", "Linux"),
    ("x86_64-pc-freebsd14", "FreeBSD"),
    ("aarch64-unknown-freebsd14", "FreeBSD"),
    ("powerpc64le-unknown-freebsd14", "FreeBSD"),
]


class JobStages(metaclass=MetaClasses.WithIter):
    CLONE_LLVM = "clone_llvm"
    BUILD_MUSL_SYSROOT = "build_musl_sysroot"
    BUILD_NINJA = "build_ninja"
    BUILD_JEMALLOC = "build_jemalloc"
    STAGE1_BUILD = "stage1_build"
    PROFILE_COLLECTION = "profile_collection"
    STAGE2_BUILD = "stage2_build"
    BOLT_OPTIMIZATION = "bolt_optimization"
    PACKAGE = "package"


def get_arch():
    machine = platform.machine()
    if machine == "x86_64":
        return "x86_64"
    elif machine == "aarch64":
        return "aarch64"
    else:
        raise RuntimeError(f"Unsupported architecture: {machine}")


def get_toolchain_file():
    arch = get_arch()
    return f"{REPO_PATH}/cmake/linux/toolchain-{arch}.cmake"


def get_musl_triple():
    return f"{get_arch()}-unknown-linux-musl"


def musl_c_flags():
    return (
        f"--target={get_musl_triple()} --sysroot={MUSL_SYSROOT}"
        f" -resource-dir={MUSL_RESOURCE_DIR}"
    )


def musl_cxx_flags():
    # `-nostdinc++`: the distro's libc++ headers next to clang are configured for glibc
    return (
        f"{musl_c_flags()} -stdlib=libc++ -nostdinc++"
        f" -isystem {MUSL_SYSROOT}/usr/include/c++/v1"
    )


def musl_exe_linker_flags():
    # Everything linked in is position-independent: clang compiles for the musl target with
    # `-fPIE` by default, and LLVM, the runtimes, zlib, zstd and jemalloc are built with `-fPIC`.
    return (
        f"-static-pie --rtlib=compiler-rt --unwindlib=libunwind"
        f" -Wl,-z,stack-size={MUSL_THREAD_STACK_SIZE}"
    )


def musl_llvm_cmake_args():
    """CMake arguments that build LLVM itself as static executables against the musl sysroot.

    The sysroot is given in the flags and `CMAKE_FIND_ROOT_PATH` rather than in `CMAKE_SYSROOT`,
    because LLVM passes `CMAKE_SYSROOT` on to the runtimes that stage 2 builds for the
    toolchain's own (glibc) default target.
    """
    return (
        f' -DCMAKE_C_FLAGS="{musl_c_flags()}"'
        f' -DCMAKE_CXX_FLAGS="{musl_cxx_flags()}"'
        f" -DCMAKE_FIND_ROOT_PATH={MUSL_SYSROOT}"
        f" -DCMAKE_FIND_ROOT_PATH_MODE_LIBRARY=ONLY"
        f" -DCMAKE_FIND_ROOT_PATH_MODE_INCLUDE=ONLY"
        f" -DCMAKE_FIND_ROOT_PATH_MODE_PACKAGE=ONLY"
        f" -DLLVM_USE_STATIC_ZSTD=ON"
        # A static executable cannot `dlopen`
        f" -DLLVM_ENABLE_PLUGINS=OFF"
    )


def shell_is_elf(path):
    """A shell condition that is true if :param path: is an ELF file (the image has no `file`)."""
    return f'[ "$(head -c 4 "{path}" | tail -c 3)" = ELF ]'


def shell_is_static_pie(path):
    """A shell condition that is true if :param path: is a static position-independent
    executable: an `ET_DYN` file without a program interpreter and without needed libraries."""
    readelf = f"llvm-readelf-{LLVM_VERSION}"
    return (
        f'{readelf} --file-header "{path}" | grep -qE \'^ +Type: +DYN \''
        f' && ! {readelf} --program-headers "{path}" | grep -qE \'^ +INTERP \''
        f' && ! {readelf} --dynamic-table "{path}" | grep -q NEEDED'
    )


def shell_has_thread_stack_size(path):
    """A shell condition that is true if the `PT_GNU_STACK` header of :param path: sets at least
    the thread stack size that musl falls back to under an unlimited `RLIMIT_STACK`."""
    return (
        f'size=$(llvm-readelf-{LLVM_VERSION} --program-headers "{path}"'
        f" | awk '$1 == \"GNU_STACK\" {{print $6}}')"
        f' && [ -n "$size" ] && [ $((size)) -ge {MUSL_THREAD_STACK_SIZE} ]'
    )


def download_and_extract(name, url, sha256):
    tarball = f"{TEMP}/{os.path.basename(url)}"
    return Result.from_commands_run(
        name=f"Download {name}",
        command=[
            f"curl -fsSL -o {tarball} {url}",
            f"echo '{sha256}  {tarball}' | sha256sum -c",
            f"tar -xzf {tarball} -C {TEMP}",
        ],
        retries=3,
    )


def clean_dirs(*dirs):
    for d in dirs:
        if os.path.exists(d):
            print(f"Cleaning {d}")
            shutil.rmtree(d, ignore_errors=True)


def write_linker_wrapper(path, lld, args, env=""):
    """Writes an executable `path` that runs `lld` with `args` and the environment `env` added.
    CMake accepts no extra linker flags (PreLoad.cmake), so the training links get them from a wrapper
    passed as LINKER_NAME. It must be named `ld.lld`: lld picks its flavor from `argv[0]`.
    The args come after the link's own arguments, so they take precedence over the same option there (lld uses the
    last value of an option)."""
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        f.write(f'#!/bin/sh\n{env} exec {lld} "$@" {args}\n')
    os.chmod(path, 0o755)


def shell_remove_ninja_outputs(build_dir, ninja, targets):
    """Shell commands that remove the files of the phony `targets` of a Ninja build, so that the next build links them again."""
    return (
        f"for t in {targets}; do"
        f" f=$({ninja} -C {build_dir} -t query $t | awk '$1 == \"input:\" {{getline; print $1; exit}}');"
        f' [ -n "$f" ] || {{ echo "no output of $t"; exit 1; }};'
        f' rm -f "{build_dir}/$f";'
        f" done"
    )


def lld_training(name, compiler_c, compiler_cxx, linker, build_dir, toolchain_file, ninja, env=""):
    """Links LLD_TRAINING_TARGETS with `linker` in a ThinLTO build of ClickHouse, with `env` added to the links,
    twice: the second link reuses the ThinLTO cache of the build directory, as a warm CI link does.
    LLD_IN_TEST=1 makes lld return from `main` instead of calling `_Exit`, so its PGO profile gets written."""
    links = (
        f"LLD_IN_TEST=1 {env} timeout --signal=INT --kill-after=120 {LLD_TRAINING_TIMEOUT}"
        f" {ninja} -C {build_dir} {LLD_TRAINING_TARGETS}"
    )
    results = [
        Result.from_commands_run(
            name=f"{name} CMake (lld, ThinLTO)",
            command=(
                f"cmake"
                f" -DCMAKE_BUILD_TYPE=None"
                f" -DENABLE_THINLTO=1"
                f" -DCMAKE_C_COMPILER={compiler_c}"
                f" -DCMAKE_CXX_COMPILER={compiler_cxx}"
                f" -DLINKER_NAME={linker}"
                f" -DCOMPILER_CACHE=disabled"
                f" -DENABLE_TESTS=0"
                f" -DENABLE_UTILS=0"
                f" -DCMAKE_TOOLCHAIN_FILE={toolchain_file}"
                f" {REPO_PATH}"
                f" -B {build_dir}"
            ),
        )
    ]
    if results[-1].is_ok():
        results.append(
            Result.from_commands_run(
                name=f"{name} links (lld, ThinLTO)",
                command=[
                    links,
                    shell_remove_ninja_outputs(build_dir, ninja, LLD_TRAINING_TARGETS),
                    links,
                ],
            )
        )
    return results


def lld_bolt_profile_check(bolt_log):
    """Fails if the BOLT optimization of lld, whose output is in `bolt_log`, had a profile for too few functions."""
    with open(bolt_log) as f:
        log = f.read()
    m = re.search(r"BOLT-INFO: (\d+) out of (\d+) functions in the binary \(([\d.]+)%\) have non-empty execution profile", log)
    if not m:
        print("No profile summary in the output of the BOLT optimization of lld")
        return False
    print(f"The BOLT profile of lld covers {m.group(1)} of {m.group(2)} functions ({m.group(3)}%)")
    return float(m.group(3)) >= LLD_BOLT_MIN_PROFILED_PERCENT


def lld_pgo_profile_check(profdata):
    """Fails if the PGO profile of lld has a nonzero count for too few functions of its ELF driver (`lld::elf`)."""
    output = Shell.get_output(f"llvm-profdata-{LLVM_VERSION} show --counts --function=_ZN3lld3elf {profdata}", strict=True)
    # One `Block counts: [c1, c2, ...]` line per function; a function ran if any of its counters is nonzero
    blocks = re.findall(r"Block counts: \[([^\]]*)\]", output)
    executed = sum(1 for b in blocks if any(c.strip() not in ("", "0") for c in b.split(",")))
    print(f"The PGO profile of lld has {executed} executed of {len(blocks)} functions of lld::elf")
    return executed >= LLD_PGO_MIN_ELF_FUNCTIONS


def parse_args():
    parser = argparse.ArgumentParser(description="Build PGO+BOLT optimized clang")
    parser.add_argument(
        "--param",
        help="Optional user-defined job start stage (for local run)",
        default=None,
    )
    return parser.parse_args()


def main():
    args = parse_args()

    stages = list(JobStages)
    stage = args.param or JobStages.CLONE_LLVM
    if stage:
        assert stage in JobStages, f"--param must be one of [{list(JobStages)}]"
        print(f"Job will start from stage [{stage}]")
        while stage in stages:
            stages.pop(0)
        stages.insert(0, stage)

    arch = get_arch()
    with_clang_tidy = arch == "aarch64"
    toolchain_file = get_toolchain_file()
    print(f"Building toolchain for {arch}")
    print(f"Using ClickHouse toolchain file: {toolchain_file}")

    os.makedirs(OUTPUT_DIR, exist_ok=True)

    res = True
    results = []

    if os.getuid() == 0:
        Shell.check(f"git config --global --add safe.directory {Utils.cwd()}")

    # Stage 0: Clone LLVM
    if res and JobStages.CLONE_LLVM in stages:
        clean_dirs(LLVM_SOURCE_DIR)
        results.append(
            Result.from_commands_run(
                name="Clone LLVM",
                # A single commit is fetched by its hash, which `git clone` cannot do.
                # The remote is named `origin` so that the version string of the compiler
                # has the URL of the repository next to the commit.
                command=[
                    f"git init --quiet {LLVM_SOURCE_DIR}",
                    f"git -C {LLVM_SOURCE_DIR} remote add origin {LLVM_REPO}",
                    f"git -C {LLVM_SOURCE_DIR} fetch --depth 1 origin {LLVM_COMMIT}",
                    f"git -C {LLVM_SOURCE_DIR} checkout --quiet --detach FETCH_HEAD",
                    f"git -C {LLVM_SOURCE_DIR} log -1 --format='LLVM commit %H'",
                ],
                retries=3,
            )
        )
        res = results[-1].is_ok()

    CUSTOM_NINJA = f"{NINJA_BUILD_DIR}/ninja"
    # Stage 0.5: Build the musl sysroot that the toolchain executables are statically linked against
    if res and JobStages.BUILD_MUSL_SYSROOT in stages:
        musl_triple = get_musl_triple()
        zlib_source_dir = f"{TEMP}/zlib-{ZLIB_VERSION}"
        zstd_source_dir = f"{TEMP}/zstd-{ZSTD_VERSION}"
        clean_dirs(
            MUSL_SYSROOT,
            MUSL_RESOURCE_DIR,
            MUSL_SOURCE_DIR,
            MUSL_BUILD_DIR,
            MUSL_COMPILER_RT_BUILD_DIR,
            MUSL_CXX_RUNTIMES_BUILD_DIR,
            zlib_source_dir,
            zstd_source_dir,
        )
        cc = f"clang-{LLVM_VERSION} {musl_c_flags()}"

        results.append(
            Result.from_commands_run(
                name="Clone musl",
                command=[
                    f"git init --quiet {MUSL_SOURCE_DIR}",
                    f"git -C {MUSL_SOURCE_DIR} fetch --depth 1 {MUSL_REPO} {MUSL_COMMIT}",
                    f"git -C {MUSL_SOURCE_DIR} checkout --quiet --detach FETCH_HEAD",
                    f"git -C {MUSL_SOURCE_DIR} log -1 --format='musl commit %H'",
                ],
                retries=3,
            )
        )
        res = results[-1].is_ok()

        for name, url, sha256 in [
            (f"zlib {ZLIB_VERSION}", ZLIB_URL, ZLIB_SHA256),
            (f"zstd {ZSTD_VERSION}", ZSTD_URL, ZSTD_SHA256),
        ]:
            if res:
                results.append(download_and_extract(name, url, sha256))
                res = results[-1].is_ok()

        # The unwind tables let exceptions and backtraces pass through musl's C code. Not
        # `--enable-debug`: its `add-cfi` scripts would add CFI to the assembly that the fork
        # already annotates by hand (`__restore_rt`), and ClickHouse's own build does not run them.
        # The kernel (uapi) headers do not depend on the libc, so the distro's are reused.
        if res:
            results.append(
                Result.from_commands_run(
                    name="Build musl",
                    command=[
                        f"mkdir -p {MUSL_BUILD_DIR}",
                        f"cd {MUSL_BUILD_DIR} && {MUSL_SOURCE_DIR}/configure"
                        f' CC="clang-{LLVM_VERSION} --target={musl_triple}"'
                        f' CFLAGS="-funwind-tables -fasynchronous-unwind-tables"'
                        f" AR=llvm-ar-{LLVM_VERSION} RANLIB=llvm-ranlib-{LLVM_VERSION}"
                        f" --prefix={MUSL_SYSROOT}/usr --disable-shared --disable-wrapper",
                        f"make -C {MUSL_BUILD_DIR} -j$(nproc) install",
                        f"cp -r /usr/include/linux /usr/include/asm-generic {MUSL_SYSROOT}/usr/include/",
                        f"cp -r /usr/include/{arch}-linux-gnu/asm {MUSL_SYSROOT}/usr/include/asm",
                        # The licenses of the libraries linked into the toolchain executables ship with them
                        f"install -D -m 644 {MUSL_SOURCE_DIR}/COPYRIGHT {MUSL_SYSROOT}/share/doc/musl/COPYRIGHT",
                        f"install -D -m 644 {zlib_source_dir}/LICENSE {MUSL_SYSROOT}/share/doc/zlib/LICENSE",
                        f"install -D -m 644 {zstd_source_dir}/LICENSE {MUSL_SYSROOT}/share/doc/zstd/LICENSE",
                    ],
                )
            )
            res = results[-1].is_ok()

        # compiler-rt for the musl target: the builtins and crtbegin/crtend replace libgcc, and the
        # profile runtime is linked into the instrumented stage 1 clang
        if res:
            compiler_rt_cmake_cmd = (
                f"cmake -G Ninja"
                f" -DLLVM_ENABLE_RUNTIMES=compiler-rt"
                f" -DCMAKE_BUILD_TYPE=Release"
                f" -DCMAKE_C_COMPILER=clang-{LLVM_VERSION}"
                f" -DCMAKE_CXX_COMPILER=clang++-{LLVM_VERSION}"
                f" -DCMAKE_C_COMPILER_TARGET={musl_triple}"
                f" -DCMAKE_CXX_COMPILER_TARGET={musl_triple}"
                f" -DCMAKE_ASM_COMPILER_TARGET={musl_triple}"
                f' -DCMAKE_C_FLAGS="{musl_c_flags()}"'
                f' -DCMAKE_CXX_FLAGS="{musl_c_flags()}"'
                f' -DCMAKE_ASM_FLAGS="{musl_c_flags()}"'
                # Nothing can be linked before the builtins exist
                f" -DCMAKE_TRY_COMPILE_TARGET_TYPE=STATIC_LIBRARY"
                f" -DCOMPILER_RT_DEFAULT_TARGET_ONLY=ON"
                f" -DCOMPILER_RT_BUILD_BUILTINS=ON"
                f" -DCOMPILER_RT_BUILD_CRT=ON"
                f" -DCOMPILER_RT_BUILD_PROFILE=ON"
                f" -DCOMPILER_RT_BUILD_SANITIZERS=OFF"
                f" -DCOMPILER_RT_BUILD_XRAY=OFF"
                f" -DCOMPILER_RT_BUILD_LIBFUZZER=OFF"
                f" -DCOMPILER_RT_BUILD_MEMPROF=OFF"
                f" -DCOMPILER_RT_BUILD_ORC=OFF"
                f" -DCOMPILER_RT_BUILD_GWP_ASAN=OFF"
                f" -DCOMPILER_RT_BUILD_CTX_PROFILE=OFF"
                f" -DCOMPILER_RT_INCLUDE_TESTS=OFF"
                f" -DLLVM_INCLUDE_TESTS=OFF"
                f" -DLLVM_ENABLE_PER_TARGET_RUNTIME_DIR=ON"
                f" -DCMAKE_INSTALL_PREFIX={MUSL_RESOURCE_DIR}"
                f" -DCOMPILER_RT_INSTALL_PATH={MUSL_RESOURCE_DIR}"
                f" -S {LLVM_SOURCE_DIR}/runtimes"
                f" -B {MUSL_COMPILER_RT_BUILD_DIR}"
            )
            results.append(
                Result.from_commands_run(
                    name="Build compiler-rt for musl",
                    command=[
                        f"mkdir -p {MUSL_RESOURCE_DIR}",
                        f'cp -r "$(clang-{LLVM_VERSION} -print-resource-dir)/include" {MUSL_RESOURCE_DIR}/',
                        compiler_rt_cmake_cmd,
                        f"ninja -C {MUSL_COMPILER_RT_BUILD_DIR} install",
                        # Fails unless the driver finds the builtins where they were installed
                        f'test -f "$({cc} --rtlib=compiler-rt -print-libgcc-file-name)"',
                    ],
                )
            )
            res = results[-1].is_ok()

        # libc++ with libc++abi merged into `libc++.a`, so that `-stdlib=libc++` links both,
        # and libunwind, linked with `--unwindlib=libunwind`
        if res:
            cxx_runtimes_cmake_cmd = (
                f"cmake -G Ninja"
                f' -DLLVM_ENABLE_RUNTIMES="libunwind;libcxxabi;libcxx"'
                f" -DCMAKE_BUILD_TYPE=Release"
                f" -DCMAKE_C_COMPILER=clang-{LLVM_VERSION}"
                f" -DCMAKE_CXX_COMPILER=clang++-{LLVM_VERSION}"
                f" -DCMAKE_C_COMPILER_TARGET={musl_triple}"
                f" -DCMAKE_CXX_COMPILER_TARGET={musl_triple}"
                f" -DCMAKE_ASM_COMPILER_TARGET={musl_triple}"
                f' -DCMAKE_C_FLAGS="{musl_c_flags()}"'
                f' -DCMAKE_CXX_FLAGS="{musl_c_flags()}"'
                f' -DCMAKE_ASM_FLAGS="{musl_c_flags()}"'
                # Nothing can be linked before libunwind exists
                f" -DCMAKE_TRY_COMPILE_TARGET_TYPE=STATIC_LIBRARY"
                # Without linking, `check_library_exists` finds any symbol. This one changes the
                # code: musl has no `__cxa_thread_atexit_impl`, so libc++abi must use its own.
                f" -DLIBCXXABI_HAS_CXA_THREAD_ATEXIT_IMPL=OFF"
                f" -DLLVM_ENABLE_PER_TARGET_RUNTIME_DIR=OFF"
                f" -DLLVM_INCLUDE_TESTS=OFF"
                f" -DLIBUNWIND_INCLUDE_TESTS=OFF"
                f" -DLIBCXXABI_INCLUDE_TESTS=OFF"
                f" -DLIBCXX_INCLUDE_TESTS=OFF"
                f" -DLIBCXX_INCLUDE_BENCHMARKS=OFF"
                f" -DLIBUNWIND_ENABLE_SHARED=OFF"
                f" -DLIBCXXABI_ENABLE_SHARED=OFF"
                f" -DLIBCXX_ENABLE_SHARED=OFF"
                f" -DLIBUNWIND_USE_COMPILER_RT=ON"
                f" -DLIBCXXABI_USE_COMPILER_RT=ON"
                f" -DLIBCXX_USE_COMPILER_RT=ON"
                f" -DLIBCXXABI_USE_LLVM_UNWINDER=ON"
                f" -DLIBCXX_ENABLE_STATIC_ABI_LIBRARY=ON"
                f" -DLIBCXX_HAS_MUSL_LIBC=ON"
                f" -DCMAKE_INSTALL_PREFIX={MUSL_SYSROOT}/usr"
                f" -S {LLVM_SOURCE_DIR}/runtimes"
                f" -B {MUSL_CXX_RUNTIMES_BUILD_DIR}"
            )
            results.append(
                Result.from_commands_run(
                    name="Build libc++ for musl",
                    command=[
                        cxx_runtimes_cmake_cmd,
                        # libc++'s header scripts import their modules from the script's directory,
                        # which `PYTHONSAFEPATH` (set by praktika) keeps off `sys.path`
                        f"env -u PYTHONSAFEPATH ninja -C {MUSL_CXX_RUNTIMES_BUILD_DIR} install",
                    ],
                )
            )
            res = results[-1].is_ok()

        # musl's x86_64 `memcpy` runs `rep movsq` at every size, which is slow for short copies, and its
        # `memmove` jumps into the same loop. ClickHouse's own implementation replaces them and `memset`.
        if res and arch == "x86_64":
            libc_archive = f"{MUSL_SYSROOT}/usr/lib/libc.a"
            results.append(
                Result.from_commands_run(
                    name="Replace memcpy, memmove and memset of musl",
                    command=[
                        f"clang++-{LLVM_VERSION} {musl_cxx_flags()} -std=c++20"
                        f" -O3 -fPIC -fasynchronous-unwind-tables -ffreestanding -fno-builtin"
                        f" -isystem {LLVM_SOURCE_DIR}/libc"
                        f" -DLIBC_NAMESPACE=__llvm_libc -DLIBC_COPT_PUBLIC_PACKAGING"
                        f" -c {REPO_PATH}/contrib/libllvmlibc-cmake/string/x86_64_mem_functions.cpp"
                        # musl archives its `.lo` objects, because clang defaults to PIE for this target
                        f" -o {MUSL_BUILD_DIR}/memcpy.lo",
                        f"llvm-ar-{LLVM_VERSION} d {libc_archive} memmove.lo memset.lo",
                        f"llvm-ar-{LLVM_VERSION} r {libc_archive} {MUSL_BUILD_DIR}/memcpy.lo",
                        # `ar r` adds a member that it does not find, and the linker would still take musl's
                        f"! grep -q __memcpy_fwd {libc_archive}",
                    ],
                )
            )
            res = results[-1].is_ok()

        # Exceptions across threads exercise libc++, libc++abi, libunwind and the thread stack size
        if res:
            test_source = f"{TEMP}/musl-sysroot-test.cpp"
            test_binary = f"{TEMP}/musl-sysroot-test"
            with open(test_source, "w") as f:
                f.write(MUSL_TEST_PROGRAM)
            results.append(
                Result.from_commands_run(
                    name="Test musl sysroot",
                    command=[
                        f"clang++-{LLVM_VERSION} {musl_cxx_flags()} {musl_exe_linker_flags()}"
                        f" -fuse-ld=lld -O2 {test_source} -o {test_binary}",
                        f"{test_binary}",
                        shell_is_static_pie(test_binary),
                    ],
                )
            )
            res = results[-1].is_ok()

        # zlib and zstd are linked into LLVM with `LLVM_ENABLE_ZLIB` and `LLVM_ENABLE_ZSTD`
        if res:
            results.append(
                Result.from_commands_run(
                    name="Build zlib for musl",
                    command=[
                        f'cd {zlib_source_dir} && CC="{cc}" CFLAGS="-O2 -fPIC"'
                        f' LDFLAGS="{musl_exe_linker_flags()} -fuse-ld=lld"'
                        f" ./configure --static --prefix={MUSL_SYSROOT}/usr",
                        f"make -C {zlib_source_dir} -j$(nproc) install",
                    ],
                )
            )
            res = results[-1].is_ok()

        if res:
            zstd_make_args = f'CC="{cc}" CFLAGS="-O3 -fPIC" PREFIX={MUSL_SYSROOT}/usr'
            results.append(
                Result.from_commands_run(
                    name="Build zstd for musl",
                    command=[
                        f"make -C {zstd_source_dir}/lib -j$(nproc) {zstd_make_args} libzstd.a",
                        f"make -C {zstd_source_dir}/lib {zstd_make_args} install-static install-includes",
                    ],
                )
            )
            res = results[-1].is_ok()

        clean_dirs(
            MUSL_SOURCE_DIR,
            MUSL_BUILD_DIR,
            MUSL_COMPILER_RT_BUILD_DIR,
            MUSL_CXX_RUNTIMES_BUILD_DIR,
            zlib_source_dir,
            zstd_source_dir,
        )

    # Stage 0.6: Build custom Ninja with timing-based scheduling
    # Ninja 1.12.1 has prev_elapsed_time_millis on Edge (populated from .ninja_log).
    # We patch EdgeWeightHeuristic to use historical build times as edge weights,
    # giving 11-21% build time reduction via critical path scheduling.
    if res and JobStages.BUILD_NINJA in stages:
        clean_dirs(NINJA_SOURCE_DIR, NINJA_BUILD_DIR)
        results.append(
            Result.from_commands_run(
                name="Clone Ninja v1.12.1",
                command=(
                    f"git clone --depth 1 --branch v1.12.1"
                    f" https://github.com/ninja-build/ninja.git {NINJA_SOURCE_DIR}"
                ),
                retries=3,
            )
        )
        res = results[-1].is_ok()

        if res:
            # Patch EdgeWeightHeuristic to use .ninja_log timing data
            results.append(
                Result.from_commands_run(
                    name="Patch Ninja EdgeWeightHeuristic",
                    command=(
                        f"sed -i 's/return edge->is_phony() ? 0 : 1;/"
                        f"int64_t w = edge->prev_elapsed_time_millis < 0 ? 1 : edge->prev_elapsed_time_millis;\\n"
                        f"  return edge->is_phony() ? 0 : w;/' {NINJA_SOURCE_DIR}/src/build.cc"
                    ),
                )
            )
            res = results[-1].is_ok()

        if res:
            results.append(
                Result.from_commands_run(
                    name="Build Ninja",
                    command=[
                        # Statically against musl, as it ships in the toolchain archive
                        f"cmake -B {NINJA_BUILD_DIR} -S {NINJA_SOURCE_DIR} -DCMAKE_BUILD_TYPE=Release -DBUILD_TESTING=OFF"
                        f" -DCMAKE_C_COMPILER=clang-{LLVM_VERSION} -DCMAKE_CXX_COMPILER=clang++-{LLVM_VERSION}"
                        f' -DCMAKE_C_FLAGS="{musl_c_flags()}" -DCMAKE_CXX_FLAGS="{musl_cxx_flags()}"'
                        f' -DCMAKE_EXE_LINKER_FLAGS="{musl_exe_linker_flags()} -fuse-ld=lld"',
                        f"cmake --build {NINJA_BUILD_DIR}",
                    ],
                )
            )
            res = results[-1].is_ok()

        if res:
            print(f"Custom Ninja built at {CUSTOM_NINJA}")
            # Clean up source dir to save space
            clean_dirs(NINJA_SOURCE_DIR)

    # Stage 0.7: Build jemalloc, which the final toolchain executables link instead of musl's malloc
    if res and JobStages.BUILD_JEMALLOC in stages:
        clean_dirs(JEMALLOC_SOURCE_DIR)
        jemalloc_tarball = f"{TEMP}/jemalloc-{JEMALLOC_VERSION}.tar.bz2"
        results.append(
            Result.from_commands_run(
                name=f"Download jemalloc {JEMALLOC_VERSION}",
                command=f"curl -fsSL -o {jemalloc_tarball} {JEMALLOC_URL}",
                retries=3,
            )
        )
        res = results[-1].is_ok()

        if res:
            # jemalloc fails to start if the kernel page is larger than its own; aarch64 kernels use up to 64 KiB.
            # Huge pages (2 MiB with 4 KiB pages) back the heap and metadata unless MALLOC_CONF says otherwise.
            # `--disable-cxx`: libc++abi's `operator new` calls `malloc`, which is jemalloc's.
            lg_page = 16 if arch == "aarch64" else 12
            results.append(
                Result.from_commands_run(
                    name="Build jemalloc",
                    command=[
                        f"echo '{JEMALLOC_SHA256}  {jemalloc_tarball}' | sha256sum -c",
                        f"tar -xjf {jemalloc_tarball} -C {TEMP}",
                        f"cd {JEMALLOC_SOURCE_DIR} && ./configure"
                        f' CC="clang-{LLVM_VERSION} {musl_c_flags()}"'
                        f' LDFLAGS="{musl_exe_linker_flags()} -fuse-ld=lld"'
                        f" EXTRA_CFLAGS=-g0"
                        f" --disable-cxx"
                        f" --with-lg-page={lg_page} --with-lg-hugepage=21"
                        f" --with-malloc-conf=thp:always,metadata_thp:always",
                        f"make -C {JEMALLOC_SOURCE_DIR} -j$(nproc) build_lib_static",
                    ],
                )
            )
            res = results[-1].is_ok()

    # Stage 1: Build instrumented clang for PGO profile collection
    # Only needs clang + lld (for compilation/linking) and compiler-rt (profiling runtime)
    if res and JobStages.STAGE1_BUILD in stages:
        clean_dirs(STAGE1_BUILD_DIR, STAGE1_INSTALL_DIR)
        os.makedirs(STAGE1_BUILD_DIR, exist_ok=True)

        cmake_cmd = (
            f"cmake -G Ninja"
            f' -DLLVM_ENABLE_PROJECTS="clang;lld"'
            f' -DLLVM_ENABLE_RUNTIMES="compiler-rt"'
            f" -DLLVM_TARGETS_TO_BUILD=Native"
            f" -DCMAKE_BUILD_TYPE=Release"
            f" -DLLVM_BUILD_INSTRUMENTED=IR"
            f" -DCMAKE_C_COMPILER=clang-{LLVM_VERSION}"
            f" -DCMAKE_CXX_COMPILER=clang++-{LLVM_VERSION}"
            f" -DLLVM_ENABLE_LLD=ON"
            f"{musl_llvm_cmake_args()}"
            f' -DCMAKE_EXE_LINKER_FLAGS="{musl_exe_linker_flags()}"'
            f" -DLLVM_ENABLE_TERMINFO=OFF"
            f" -DLLVM_ENABLE_ZLIB=FORCE_ON"
            f" -DLLVM_ENABLE_ZSTD=FORCE_ON"
            f" -DCMAKE_INSTALL_PREFIX={STAGE1_INSTALL_DIR}"
            f" -S {LLVM_SOURCE_DIR}/llvm"
            f" -B {STAGE1_BUILD_DIR}"
        )
        results.append(
            Result.from_commands_run(
                name="Stage 1 CMake (instrumented clang)",
                command=cmake_cmd,
            )
        )
        res = results[-1].is_ok()

        if res:
            results.append(
                Result.from_commands_run(
                    name="Stage 1 Build (instrumented clang)",
                    command=f"{CUSTOM_NINJA} -C {STAGE1_BUILD_DIR} clang lld",
                )
            )
            res = results[-1].is_ok()

        if res:
            results.append(
                Result.from_commands_run(
                    name="Stage 1 Install",
                    command=(
                        f"{CUSTOM_NINJA} -C {STAGE1_BUILD_DIR}"
                        f" install-clang install-clang-resource-headers install-lld"
                    ),
                )
            )
            res = results[-1].is_ok()

        # Install compiler-rt headers (xray, sanitizer, etc.) into the clang resource
        # directory so that ClickHouse can find <xray/xray_interface.h> when compiled
        # with this toolchain.
        if res:
            resource_dirs = glob.glob(
                f"{STAGE1_INSTALL_DIR}/lib/clang/*/include"
            )
            if resource_dirs:
                resource_include = resource_dirs[0]
                results.append(
                    Result.from_commands_run(
                        name="Install compiler-rt headers",
                        command=(
                            f"cp -r {LLVM_SOURCE_DIR}/compiler-rt/include/xray"
                            f" {resource_include}/xray"
                        ),
                    )
                )
                res = results[-1].is_ok()
            else:
                print(
                    f"WARNING: No clang resource directory found in"
                    f" {STAGE1_INSTALL_DIR}/lib/clang/*/include"
                )

    # Stage 2: Profile collection - build ClickHouse with instrumented clang
    if res and JobStages.PROFILE_COLLECTION in stages:
        clean_dirs(CH_PROFILE_BUILD_DIR, CH_LLD_PROFILE_BUILD_DIR, LLD_PROFRAW_DIR)
        if os.path.exists(LLD_PROFDATA_PATH):
            os.remove(LLD_PROFDATA_PATH)
        profraw_dir = f"{STAGE1_BUILD_DIR}/profiles"

        # Checkout submodules first
        results.append(
            Result.from_commands_run(
                name="Checkout submodules for profile collection",
                command=[
                    f"git -C {REPO_PATH} submodule sync",
                    f"git -C {REPO_PATH} submodule init",
                    f"{REPO_PATH}/contrib/update-submodules.sh --max-procs 10",
                ],
                retries=3,
            )
        )
        res = results[-1].is_ok()

        # The build links with the distro lld through a wrapper: the instrumented lld never writes a profile unless
        # LLD_IN_TEST=1 (lld exits with `_Exit`), and its multithreaded value profiling uses non-atomic updates on
        # aarch64, which can make a link spin forever. After the build, the wrapper is switched to the instrumented lld.
        lld_wrapper = f"{LLD_PGO_LINKER_DIR}/ld.lld"
        if res:
            os.makedirs(profraw_dir, exist_ok=True)
            # A compiler launcher spreads the processes over PGO_PROFILE_POOLS pools by their pid; the profile
            # runtime picks the file of the pool by the pid too, which gives 9 * PGO_PROFILE_POOLS files.
            with open(PGO_PROFILE_LAUNCHER, "w") as f:
                f.write(
                    "#!/bin/sh\n"
                    f'LLVM_PROFILE_FILE="{profraw_dir}/pool$(($$ % {PGO_PROFILE_POOLS}))-%9m.profraw"\n'
                    "export LLVM_PROFILE_FILE\n"
                    'exec "$@"\n'
                )
            os.chmod(PGO_PROFILE_LAUNCHER, 0o755)
            write_linker_wrapper(lld_wrapper, f"ld.lld-{LLVM_VERSION}", "")
            cmake_cmd = (
                f"cmake"
                f" -DCMAKE_BUILD_TYPE=None"
                f" -DENABLE_THINLTO=0"
                f" -DCMAKE_C_COMPILER={STAGE1_INSTALL_DIR}/bin/clang"
                f" -DCMAKE_CXX_COMPILER={STAGE1_INSTALL_DIR}/bin/clang++"
                f" -DCMAKE_C_COMPILER_LAUNCHER={PGO_PROFILE_LAUNCHER}"
                f" -DCMAKE_CXX_COMPILER_LAUNCHER={PGO_PROFILE_LAUNCHER}"
                f" -DLINKER_NAME={lld_wrapper}"
                f" -DCOMPILER_CACHE=disabled"
                f" -DENABLE_TESTS=0"
                f" -DENABLE_UTILS=0"
                f" -DCMAKE_TOOLCHAIN_FILE={toolchain_file}"
                f" {REPO_PATH}"
                f" -B {CH_PROFILE_BUILD_DIR}"
            )
            results.append(
                Result.from_commands_run(
                    name="Profile collection CMake",
                    command=cmake_cmd,
                )
            )
            res = results[-1].is_ok()

        clickhouse_linked = False
        if res:
            # Build may fail at link step but profraw files from compilation
            # steps are still useful for PGO
            build_result = Result.from_commands_run(
                name="Profile collection build (ClickHouse)",
                command=f"{CUSTOM_NINJA} -C {CH_PROFILE_BUILD_DIR} clickhouse",
            )
            clickhouse_linked = build_result.is_ok()
            if not build_result.is_ok():
                print(
                    "ClickHouse build finished with errors"
                    " (link failures with instrumented compiler are expected)."
                    " Profraw files from compilation steps should still be available."
                )
                build_result.status = Result.Status.OK
                build_result.info = "Build failed at link step (expected); profraw files collected"
            results.append(build_result)

        # Save .ninja_log for packaging (contains build timing data for scheduling), before the training relink
        # below adds the duration of an instrumented single-threaded link to it
        ninja_log_src = f"{CH_PROFILE_BUILD_DIR}/.ninja_log"
        ninja_log_saved = f"{TEMP}/clickhouse-ninja-log"
        if os.path.exists(ninja_log_src):
            shutil.copy2(ninja_log_src, ninja_log_saved)
            print(f"Saved .ninja_log ({os.path.getsize(ninja_log_saved)} bytes)")
        else:
            print("WARNING: .ninja_log not found after profile collection build")

        # PGO training for lld's own work (best-effort): the clang runs above give no profile to the code that runs only in
        # lld: the ELF driver (symbol resolution, relocation scan, ICF, output), and, for ThinLTO, bitcode loading, function
        # import and the IR verifier. Its profile is collected and merged on its own, and joins the merge below only if that
        # succeeded. `--threads=1 --thinlto-jobs=1` (one ThinLTO job: the ThinLTO link flags of ClickHouse pass
        # `--thinlto-jobs=all`, which overrides `--threads`) avoids the multithreaded value profiling problem described
        # above, and each lld process writes a profile file of its own, so lld never waits for a lock.
        if res:
            lld_env = f"LLD_IN_TEST=1 LLVM_PROFILE_FILE={LLD_PROFRAW_DIR}/lld-%p.profraw"
            lld_args = "--threads=1 --thinlto-jobs=1"
            lld_results = [
                Result.from_commands_run(
                    name="Profile collection wrapper (lld)",
                    command=lambda: (
                        os.makedirs(LLD_PROFRAW_DIR, exist_ok=True)
                        or write_linker_wrapper(lld_wrapper, f"{STAGE1_INSTALL_DIR}/bin/ld.lld", lld_args, lld_env)
                        or True
                    ),
                )
            ]
            # The non-LTO link of `clickhouse`, which most CI builds do, with the objects that the build above compiled
            if lld_results[-1].is_ok() and clickhouse_linked:
                lld_results.append(
                    Result.from_commands_run(
                        name="Profile collection relink (lld, non-LTO)",
                        command=[
                            shell_remove_ninja_outputs(CH_PROFILE_BUILD_DIR, CUSTOM_NINJA, "clickhouse"),
                            f"timeout --signal=INT --kill-after=120 {LLD_TRAINING_TIMEOUT}"
                            f" {CUSTOM_NINJA} -C {CH_PROFILE_BUILD_DIR} clickhouse",
                            # The profile runtime does not report a failed write in the exit code
                            f"ls {LLD_PROFRAW_DIR}/lld-*.profraw",
                        ],
                    )
                )
            if lld_results[-1].is_ok():
                lld_results += lld_training(
                    "Profile collection",
                    f"clang-{LLVM_VERSION}",
                    f"clang++-{LLVM_VERSION}",
                    lld_wrapper,
                    CH_LLD_PROFILE_BUILD_DIR,
                    toolchain_file,
                    CUSTOM_NINJA,
                    env=f"LLVM_OVERRIDE_PRODUCER={LLD_TRAINING_PRODUCER}",
                )
            lld_ok = lld_results[-1].is_ok() and bool(glob.glob(f"{LLD_PROFRAW_DIR}/*.profraw"))
            if lld_ok:
                lld_results.append(
                    Result.from_commands_run(
                        name="Merge PGO profiles (lld)",
                        command=f"llvm-profdata-{LLVM_VERSION} merge -output={LLD_PROFDATA_PATH} {LLD_PROFRAW_DIR}",
                    )
                )
                lld_ok = lld_results[-1].is_ok()
            if not lld_ok:
                print("lld profile collection failed; lld gets only the profile of the clang runs")
                for r in lld_results:
                    r.status = Result.Status.SKIPPED
                if os.path.exists(LLD_PROFDATA_PATH):
                    os.remove(LLD_PROFDATA_PATH)
            results.extend(lld_results)
            # A training that ran but profiled almost nothing of lld fails the job
            if lld_ok:
                results.append(
                    Result.from_commands_run(
                        name="Check PGO profile coverage (lld)",
                        command=lambda: lld_pgo_profile_check(LLD_PROFDATA_PATH),
                    )
                )
                res = results[-1].is_ok()
            clean_dirs(CH_LLD_PROFILE_BUILD_DIR, LLD_PGO_LINKER_DIR, LLD_PROFRAW_DIR)

        # Merge profraw files with the matching `llvm-profdata` (it supports the zlib-compressed
        # profile format the instrumented clang can emit)
        if res and os.path.isdir(profraw_dir) and os.listdir(profraw_dir):
            lld_profdata = f" {LLD_PROFDATA_PATH}" if os.path.isfile(LLD_PROFDATA_PATH) else ""
            results.append(
                Result.from_commands_run(
                    name="Merge PGO profiles",
                    command=(
                        f"llvm-profdata-{LLVM_VERSION} merge"
                        f" -output={PROFDATA_PATH}"
                        f" {profraw_dir}{lld_profdata}"
                    ),
                )
            )
            res = results[-1].is_ok()
        elif res:
            print(f"ERROR: No profraw files found in {profraw_dir}")
            res = False

        # Clean up to free disk space (~80 GB)
        print("Cleaning Stage 1 build and CH profile build to free disk space")
        clean_dirs(STAGE1_BUILD_DIR, CH_PROFILE_BUILD_DIR, STAGE1_INSTALL_DIR)
        if os.path.exists(PGO_PROFILE_LAUNCHER):
            os.remove(PGO_PROFILE_LAUNCHER)

    # Stage 3: Build PGO-optimized clang with all projects/targets and BOLT-ready flags
    if res and JobStages.STAGE2_BUILD in stages:
        clean_dirs(STAGE2_BUILD_DIR, STAGE2_INSTALL_DIR)
        os.makedirs(STAGE2_BUILD_DIR, exist_ok=True)

        builtin_targets = ";".join(t for t, _ in CROSS_BUILTIN_TARGETS)

        # Create a minimal stub sysroot for cross-target builtins compilation.
        # Uses --sysroot to isolate from host headers, -ffreestanding for
        # compiler-provided headers (stdint.h, stddef.h, etc.), and
        # COMPILER_RT_BAREMETAL_BUILD=ON to exclude files needing full libc.
        # Remaining files need only a few OS headers which we stub out here.
        cross_sysroot = f"{TEMP}/cross-builtins-sysroot"
        cross_inc = f"{cross_sysroot}/include"
        for subdir in ["", "sys", "linux", "asm"]:
            os.makedirs(f"{cross_inc}/{subdir}", exist_ok=True)

        with open(f"{cross_inc}/assert.h", "w") as f:
            f.write(
                "#define assert(x) ((void)0)\n"
                "#define static_assert _Static_assert\n"
            )
        with open(f"{cross_inc}/sys/auxv.h", "w") as f:
            # Stubs for cpu_model/aarch64.c (FreeBSD: elf_aux_info, Linux: getauxval)
            f.write(
                "#pragma once\n"
                "#define AT_HWCAP 16\n"
                "#define AT_HWCAP2 26\n"
                "int elf_aux_info(int, void *, int);\n"
                "unsigned long getauxval(unsigned long);\n"
            )
        with open(f"{cross_inc}/linux/unistd.h", "w") as f:
            f.write("#include <asm/unistd.h>\n")
        with open(f"{cross_inc}/asm/unistd.h", "w") as f:
            # Stub for clear_cache.c on riscv64
            f.write("#define __NR_riscv_flush_icache 259\n")

        cross_flags = (
            f"-ffreestanding --sysroot={cross_sysroot} -isystem {cross_inc}"
        )
        builtin_cmake_args = " ".join(
            f"-DBUILTINS_{triple}_CMAKE_SYSTEM_NAME={system}"
            f" -DBUILTINS_{triple}_COMPILER_RT_BAREMETAL_BUILD=ON"
            f' -DBUILTINS_{triple}_CMAKE_C_FLAGS="{cross_flags}"'
            f' -DBUILTINS_{triple}_CMAKE_CXX_FLAGS="{cross_flags}"'
            for triple, system in CROSS_BUILTIN_TARGETS
        )

        components = STAGE2_DISTRIBUTION_COMPONENTS + (
            ["clang-tidy"] if with_clang_tidy else []
        )
        cmake_cmd = (
            f"cmake -G Ninja"
            f' -DLLVM_ENABLE_PROJECTS="{STAGE2_LLVM_PROJECTS}"'
            f' -DLLVM_ENABLE_RUNTIMES="compiler-rt"'
            f' -DLLVM_TARGETS_TO_BUILD="{STAGE2_LLVM_TARGETS}"'
            f' -DLLVM_DISTRIBUTION_COMPONENTS="{";".join(components)}"'
            # Otherwise the runtimes depend on the test tools (`opt`, `lli`, `FileCheck`, ...)
            f" -DLLVM_INCLUDE_TESTS=OFF"
            f" -DCMAKE_BUILD_TYPE=Release"
            f" -DLLVM_PROFDATA_FILE={PROFDATA_PATH}"
            f" -DCMAKE_C_COMPILER=clang-{LLVM_VERSION}"
            f" -DCMAKE_CXX_COMPILER=clang++-{LLVM_VERSION}"
            f" -DLLVM_ENABLE_LLD=ON"
            f" -DLLVM_ENABLE_LTO=Thin"
            f"{musl_llvm_cmake_args()}"
            # jemalloc replaces musl's malloc: a member of `libc.a` is only pulled for symbols still undefined
            f' -DCMAKE_EXE_LINKER_FLAGS="{musl_exe_linker_flags()} -Wl,--emit-relocs,-znow -Wl,--whole-archive {JEMALLOC_LIBRARY} -Wl,--no-whole-archive"'
            f' -DCMAKE_SHARED_LINKER_FLAGS="-Wl,--emit-relocs,-znow"'
            f" -DLLVM_ENABLE_TERMINFO=OFF"
            f" -DLLVM_ENABLE_ZLIB=FORCE_ON"
            f" -DLLVM_ENABLE_ZSTD=FORCE_ON"
            f" -DLLVM_BINUTILS_INCDIR=/usr/include"
            f' -DLLVM_BUILTIN_TARGETS="{builtin_targets}"'
            f" {builtin_cmake_args}"
            f" -DCMAKE_INSTALL_PREFIX={STAGE2_INSTALL_DIR}"
            f" -S {LLVM_SOURCE_DIR}/llvm"
            f" -B {STAGE2_BUILD_DIR}"
        )
        results.append(
            Result.from_commands_run(
                name="Stage 2 CMake (PGO-optimized clang)",
                command=cmake_cmd,
            )
        )
        res = results[-1].is_ok()

        # The default target would build every LLVM tool, test utility and fuzzer, each
        # one a separate ThinLTO link, so build only the distribution
        if res:
            results.append(
                Result.from_commands_run(
                    name="Stage 2 Build",
                    command=f"{CUSTOM_NINJA} -C {STAGE2_BUILD_DIR} distribution",
                )
            )
            res = results[-1].is_ok()

        if res:
            results.append(
                Result.from_commands_run(
                    name="Stage 2 Install",
                    command=f"{CUSTOM_NINJA} -C {STAGE2_BUILD_DIR} install-distribution",
                )
            )
            res = results[-1].is_ok()

        # Clean stage2 build dir, keep install
        print("Cleaning Stage 2 build directory to free disk space")
        clean_dirs(STAGE2_BUILD_DIR)

    # Stage 4: BOLT optimization (best-effort)
    # BOLT can fail due to architecture-specific issues (e.g., ADR relaxation
    # on aarch64 with AMDGPU code, before that backend was dropped) or disk space constraints (fdata files are
    # ~15 MB per compilation unit). If BOLT fails, we still have a PGO-optimized
    # toolchain which provides ~23% compilation speedup.
    if res and JobStages.BOLT_OPTIMIZATION in stages:
        bolt_ok = True
        bolt_results = []
        clang_binary = f"{STAGE2_INSTALL_DIR}/bin/clang-{LLVM_VERSION}"

        # Find the actual clang binary (it may be a different version than expected)
        if not os.path.exists(clang_binary):
            candidates = sorted(
                glob.glob(f"{STAGE2_INSTALL_DIR}/bin/clang-[0-9]*"),
                reverse=True,
            )
            if candidates:
                clang_binary = candidates[0]
            else:
                clang_binary = f"{STAGE2_INSTALL_DIR}/bin/clang"

        clang_basename = os.path.basename(clang_binary)
        print(f"BOLT target binary: {clang_binary}")
        llvm_bolt = f"{STAGE2_INSTALL_DIR}/bin/llvm-bolt"
        merge_fdata = f"{STAGE2_INSTALL_DIR}/bin/merge-fdata"
        clang_instrumented = f"{clang_binary}.inst"
        clang_bolted = f"{clang_binary}.bolt"
        clangpp_inst = None  # set in step 2 if BOLT instrumentation succeeds

        clean_dirs(BOLT_PROFILES_DIR, CH_BOLT_BUILD_DIR)
        os.makedirs(BOLT_PROFILES_DIR, exist_ok=True)

        # Step 1: Instrument clang with BOLT
        # A static executable has no finalization hook for BOLT, so the profile is written by a
        # watcher process forked at startup: with `-instrumentation-no-counters-clear` it writes
        # the profile once clang exits (a clang process outliving the sleep time also writes
        # cumulative intermediate profiles).
        result = Result.from_commands_run(
            name="BOLT instrument clang",
            command=(
                f"{llvm_bolt} {clang_binary}"
                f" -o {clang_instrumented}"
                f" -instrument"
                f" --instrumentation-file-append-pid"
                f" --instrumentation-file={BOLT_PROFILES_DIR}/prof"
                f" --instrumentation-sleep-time=3600"
                f" --instrumentation-no-counters-clear"
            ),
        )
        bolt_results.append(result)
        if not result.is_ok():
            bolt_ok = False
            print(
                "BOLT instrumentation failed"
                " (it used to fail on aarch64 with the AMDGPU backend, which is no longer built)."
                " Continuing with PGO-only toolchain."
            )

        # Step 2: Create symlinks for the instrumented binary so cmake can
        # use it as both C and C++ compiler (clang dispatches based on argv[0])
        if bolt_ok:
            inst_dir = os.path.dirname(clang_instrumented)
            clangpp_inst = os.path.join(inst_dir, "clang++.inst")
            try:
                if os.path.exists(clangpp_inst):
                    os.remove(clangpp_inst)
                os.symlink(os.path.basename(clang_instrumented), clangpp_inst)
                print(f"Created symlink: {clangpp_inst} -> {os.path.basename(clang_instrumented)}")
            except OSError as e:
                print(f"Failed to create clang++ symlink: {e}")
                bolt_ok = False

        # Step 3: Configure ClickHouse build with BOLT-instrumented clang
        if bolt_ok:
            cmake_cmd = (
                f"cmake"
                f" -DCMAKE_BUILD_TYPE=None"
                f" -DENABLE_THINLTO=0"
                f" -DCMAKE_C_COMPILER={clang_instrumented}"
                f" -DCMAKE_CXX_COMPILER={clangpp_inst}"
                f" -DCOMPILER_CACHE=disabled"
                f" -DENABLE_TESTS=0"
                f" -DENABLE_UTILS=0"
                f" -DCMAKE_TOOLCHAIN_FILE={toolchain_file}"
                f" {REPO_PATH}"
                f" -B {CH_BOLT_BUILD_DIR}"
            )
            result = Result.from_commands_run(
                name="BOLT profile collection CMake",
                command=cmake_cmd,
            )
            bolt_results.append(result)
            if not result.is_ok():
                bolt_ok = False
                print("BOLT profile collection cmake failed. Continuing with PGO-only.")

        # Step 4: Time-limited build to collect BOLT profiles
        # Each clang process writes a ~15 MB fdata file; see BOLT_PROFILE_TIMEOUT.
        if bolt_ok:
            result = Result.from_commands_run(
                name="BOLT profile collection build (time-limited)",
                command=(
                    f"bash -c 'timeout --signal=INT --kill-after=120"
                    f" {BOLT_PROFILE_TIMEOUT}"
                    f" {CUSTOM_NINJA} -k0"
                    f" -C {CH_BOLT_BUILD_DIR} clickhouse"
                    f" ; exit 0'"
                ),
            )
            bolt_results.append(result)

            # The watcher processes notice their clang has exited within a second and only then
            # write the profile. They are named like the instrumented `clang-<version>.inst` and
            # `clang++.inst`; matching the process name, not the command line, skips this shell.
            # Exited watchers are orphans that the container's init (this job) never reaps, so
            # zombies are not counted.
            result = Result.from_commands_run(
                name="Wait for BOLT profile writers",
                command=(
                    "timeout 120 bash -c 'while ps -eo stat=,comm="
                    " | awk \"\\$1 !~ /^Z/ && \\$2 ~ /\\\\.inst\\$/ {found = 1} END {exit !found}\";"
                    " do sleep 1; done'"
                ),
            )
            bolt_results.append(result)
            if not result.is_ok():
                bolt_ok = False
                print("BOLT profile writers did not finish. Continuing with PGO-only.")

            # Check if we collected any profiles
            fdata_files = glob.glob(f"{BOLT_PROFILES_DIR}/prof.*")
            if not fdata_files:
                bolt_ok = False
                print("No BOLT fdata profiles collected. Continuing with PGO-only.")
            else:
                print(f"Collected {len(fdata_files)} BOLT profile files")

        # Step 5: Merge BOLT profiles
        if bolt_ok:
            result = Result.from_commands_run(
                name="Merge BOLT profiles",
                command=(
                    f"{merge_fdata} -o {BOLT_FDATA_PATH}"
                    f" {BOLT_PROFILES_DIR}/prof.*"
                ),
            )
            bolt_results.append(result)
            if not result.is_ok():
                bolt_ok = False
                print("BOLT profile merge failed. Continuing with PGO-only.")

        # Step 6: Apply BOLT optimization
        # Flags: see `BOLT_OPTIMIZE_FLAGS`.
        if bolt_ok:
            result = Result.from_commands_run(
                name="BOLT optimize clang",
                command=(
                    f"{llvm_bolt} {clang_binary}"
                    f" -o {clang_bolted}"
                    f" -data={BOLT_FDATA_PATH}"
                    f" {BOLT_OPTIMIZE_FLAGS}"
                ),
            )
            bolt_results.append(result)
            if not result.is_ok():
                bolt_ok = False
                print("BOLT optimization failed. Continuing with PGO-only.")

        # Step 7: Replace original binary with BOLTed version
        if bolt_ok:
            result = Result.from_commands_run(
                name="Install BOLTed clang",
                command=f"mv {clang_bolted} {clang_binary}",
            )
            bolt_results.append(result)
            if not result.is_ok():
                bolt_ok = False

        if bolt_ok:
            print("BOLT optimization applied successfully")
            results.extend(bolt_results)
        else:
            print("Packaging PGO-only toolchain (BOLT was skipped or failed)")
            # Mark all BOLT results as skipped so they don't fail the overall job
            for r in bolt_results:
                r.status = Result.Status.SKIPPED
            results.extend(bolt_results)

        # Clean up BOLT intermediates
        print("Cleaning BOLT intermediate files")
        clean_dirs(CH_BOLT_BUILD_DIR, BOLT_PROFILES_DIR)
        # `lexists`: `clang++.inst` is a symlink to `clang_instrumented`, which is removed first
        for f in [clang_instrumented, clangpp_inst, BOLT_FDATA_PATH, clang_bolted]:
            try:
                if f and os.path.lexists(f):
                    os.remove(f)
            except OSError:
                pass

        # BOLT for lld (best-effort, independent of the clang result above), trained on the same links as its PGO.
        lld_binary = f"{STAGE2_INSTALL_DIR}/bin/lld"
        # lld picks its flavor from argv[0]
        lld_instrumented = f"{LLD_BOLT_INSTRUMENTED_DIR}/ld.lld"
        lld_bolted = f"{lld_binary}.bolt"
        lld_bolt_log = f"{TEMP}/bolt-lld.log"
        clean_dirs(LLD_BOLT_PROFILES_DIR, LLD_BOLT_INSTRUMENTED_DIR, CH_LLD_BOLT_BUILD_DIR)
        lld_results = []
        if os.path.isfile(lld_binary):
            # As for clang, a watcher process writes the profile; ninja waits for it, as it holds the link's output pipe.
            lld_results.append(
                Result.from_commands_run(
                    name="BOLT instrument lld",
                    command=(
                        f"mkdir -p {LLD_BOLT_PROFILES_DIR} {LLD_BOLT_INSTRUMENTED_DIR}"
                        f" && {llvm_bolt} {lld_binary}"
                        f" -o {lld_instrumented}"
                        f" -instrument"
                        f" --instrumentation-file-append-pid"
                        f" --instrumentation-file={LLD_BOLT_PROFILES_DIR}/prof"
                        f" --instrumentation-sleep-time=3600"
                        f" --instrumentation-no-counters-clear"
                    ),
                )
            )
        if lld_results and lld_results[-1].is_ok():
            lld_results += lld_training(
                "BOLT profile collection",
                f"{STAGE2_INSTALL_DIR}/bin/clang",
                f"{STAGE2_INSTALL_DIR}/bin/clang++",
                lld_instrumented,
                CH_LLD_BOLT_BUILD_DIR,
                toolchain_file,
                CUSTOM_NINJA,
            )
        lld_ok = bool(lld_results) and lld_results[-1].is_ok() and bool(glob.glob(f"{LLD_BOLT_PROFILES_DIR}/prof.*"))
        if lld_ok:
            lld_results.append(
                Result.from_commands_run(
                    name="Merge BOLT profiles (lld)",
                    command=f"{merge_fdata} -o {LLD_BOLT_FDATA_PATH} {LLD_BOLT_PROFILES_DIR}/prof.*",
                )
            )
            lld_ok = lld_results[-1].is_ok()
        if lld_ok:
            lld_results.append(
                Result.from_commands_run(
                    name="BOLT optimize lld",
                    # The output is kept for the coverage check below
                    command=(
                        f"{llvm_bolt} {lld_binary} -o {lld_bolted} -data={LLD_BOLT_FDATA_PATH} {BOLT_OPTIMIZE_FLAGS}"
                        f" > {lld_bolt_log} 2>&1; status=$?; cat {lld_bolt_log}; [ $status -eq 0 ]"
                    ),
                )
            )
            lld_ok = lld_results[-1].is_ok()
        if lld_ok:
            # A training that ran but profiled almost nothing of lld fails the job instead of shipping that lld
            results.extend(lld_results)
            results.append(
                Result.from_commands_run(
                    name="Check BOLT profile coverage (lld)",
                    command=lambda: lld_bolt_profile_check(lld_bolt_log),
                )
            )
            res = results[-1].is_ok()
            if res:
                results.append(Result.from_commands_run(name="Install BOLTed lld", command=f"mv {lld_bolted} {lld_binary}"))
                res = results[-1].is_ok()
            if res:
                print("BOLT optimization of lld applied successfully")
        else:
            print("Packaging the PGO-only lld (its BOLT step was skipped or failed)")
            for r in lld_results:
                r.status = Result.Status.SKIPPED
            results.extend(lld_results)
        clean_dirs(CH_LLD_BOLT_BUILD_DIR, LLD_BOLT_PROFILES_DIR, LLD_BOLT_INSTRUMENTED_DIR)
        Shell.check(f"rm -f {LLD_BOLT_FDATA_PATH} {lld_bolted} {lld_bolt_log}")

    # Stage 5: Package
    if res and JobStages.PACKAGE in stages:
        # Copy custom Ninja binary into the toolchain
        if os.path.exists(CUSTOM_NINJA):
            ninja_dest = f"{STAGE2_INSTALL_DIR}/bin/ninja"
            shutil.copy2(CUSTOM_NINJA, ninja_dest)
            os.chmod(ninja_dest, 0o755)
            print(f"Installed custom Ninja to {ninja_dest}")

        # Copy .ninja_log for pre-seeding CI builds
        ninja_log_saved = f"{TEMP}/clickhouse-ninja-log"
        if os.path.exists(ninja_log_saved):
            ninja_log_dir = f"{STAGE2_INSTALL_DIR}/{NINJA_LOG_SHARE_DIR}"
            os.makedirs(ninja_log_dir, exist_ok=True)
            shutil.copy2(ninja_log_saved, f"{ninja_log_dir}/ninja_log")
            print(f"Installed .ninja_log to {ninja_log_dir}/ninja_log")

        # LLVM installs the versioned `clang-<version>` plus unversioned
        # `clang++`->`clang`->`clang-<version>`, but not a versioned `clang++-<version>`. ClickHouse
        # selects compilers by versioned name, so without this the C++ compiler resolves to whatever
        # `clang++-<version>` is elsewhere on PATH (e.g. a distro one) while C/ASM use this
        # toolchain - a silent mismatch. Add the missing symlink.
        clangpp = f"{STAGE2_INSTALL_DIR}/bin/clang++-{LLVM_VERSION}"
        if not os.path.lexists(clangpp):
            os.symlink("clang", clangpp)
            print(f"Created symlink {clangpp} -> clang")

        # `cmake/clang_tidy.cmake` looks for the versioned name first
        clang_tidy = f"{STAGE2_INSTALL_DIR}/bin/clang-tidy"
        clang_tidy_versioned = f"{clang_tidy}-{LLVM_VERSION}"
        if with_clang_tidy and not os.path.lexists(clang_tidy_versioned):
            os.symlink("clang-tidy", clang_tidy_versioned)
            print(f"Created symlink {clang_tidy_versioned} -> clang-tidy")

        results.append(
            Result.from_commands_run(
                name="Check that executables are static PIE",
                command=(
                    f"for f in {STAGE2_INSTALL_DIR}/bin/*; do"
                    f' [ -L "$f" ] && continue;'
                    f" {shell_is_elf('$f')} || continue;"
                    f" {{ {shell_is_static_pie('$f')}; }} || {{ echo \"$f is not a static position-independent executable\"; exit 1; }};"
                    f" {shell_has_thread_stack_size('$f')} || {{ echo \"$f has no {MUSL_THREAD_STACK_SIZE} byte PT_GNU_STACK\"; exit 1; }};"
                    f" done"
                ),
            )
        )
        res = results[-1].is_ok()

        # Strip ELF executables and shared libraries to reduce archive size
        # (relocations from --emit-relocs and LTO symbols are no longer needed).
        # Check the ELF magic to skip scripts (Python, Perl, shell) that strip cannot handle.
        # The executables are stripped with `llvm-strip`: BOLT puts the program header table of
        # `clang` into the segment it adds, and GNU `strip` moves that segment in the file
        # (`section `.eh_frame_hdr' can't be allocated in segment`), after which `clang` does
        # not start. `llvm-strip` keeps the layout of the segments.
        if res:
            results.append(
                Result.from_commands_run(
                    name="Strip binaries",
                    command=(
                        f"find {STAGE2_INSTALL_DIR}/bin -type f -executable | while read -r f; do"
                        f" {shell_is_elf('$f')} || continue;"
                        f' llvm-strip-{LLVM_VERSION} --strip-unneeded "$f" || exit 1;'
                        f" done"
                        f" && find {STAGE2_INSTALL_DIR}/lib -name '*.so*' -type f"
                        f" -exec strip --strip-unneeded {{}} +"
                    ),
                )
            )
            res = results[-1].is_ok()

        # With an unlimited `RLIMIT_STACK`, musl sizes thread stacks from `PT_GNU_STACK` alone. A
        # deeply nested expression scanned by the worker threads of `-fmodules-driver` overflows
        # musl's 128 KiB default, so this checks the final (BOLTed, stripped) compiler.
        if res:
            stack_test_source = f"{TEMP}/toolchain-thread-stack-test.cpp"
            with open(stack_test_source, "w") as f:
                f.write("#if " + "(" * 1024 + "1" + ")" * 1024 + "\n#endif\n")
            clangpp_final = f"{STAGE2_INSTALL_DIR}/bin/clang++"
            stack_test = (
                f"{clangpp_final} -std=c++20 -fmodules-driver -fsyntax-only"
                f" {stack_test_source} {stack_test_source}"
            )
            results.append(
                Result.from_commands_run(
                    name="Test thread stack size of clang",
                    command=[
                        f"bash -c 'ulimit -s 8192 && {stack_test}'",
                        f"bash -c 'ulimit -s unlimited && {stack_test}'",
                    ],
                )
            )
            res = results[-1].is_ok()

        # Nothing runs the final (PGO, BOLTed, stripped) lld before the toolchain is used, so link a program with it,
        # without and with ThinLTO (twice, the second time from the ThinLTO cache), and run it
        if res:
            lld_test_dir = f"{TEMP}/toolchain-lld-test"
            clean_dirs(lld_test_dir)
            os.makedirs(lld_test_dir)
            lld_test_source = f"{lld_test_dir}/test.cpp"
            with open(lld_test_source, "w") as f:
                f.write(MUSL_TEST_PROGRAM)
            link = (
                f"{STAGE2_INSTALL_DIR}/bin/clang++ {musl_cxx_flags()} {musl_exe_linker_flags()}"
                f" --ld-path={STAGE2_INSTALL_DIR}/bin/ld.lld -O2 {lld_test_source}"
            )
            thinlto = f"-flto=thin -Wl,--thinlto-cache-dir={lld_test_dir}/cache"
            results.append(
                Result.from_commands_run(
                    name="Test lld",
                    command=[
                        f"{link} -o {lld_test_dir}/test",
                        f"{lld_test_dir}/test",
                        f"{link} {thinlto} -o {lld_test_dir}/test-lto",
                        f"{lld_test_dir}/test-lto",
                        f"{link} {thinlto} -o {lld_test_dir}/test-lto-cached",
                        f"{lld_test_dir}/test-lto-cached",
                        f"cmp {lld_test_dir}/test-lto {lld_test_dir}/test-lto-cached",
                    ],
                )
            )
            res = results[-1].is_ok()
            clean_dirs(lld_test_dir)

        # `custom-inc-dec-in-expression` is defined under `CustomChecks` in `.clang-tidy`
        if res and with_clang_tidy:
            clang_tidy_test_source = f"{TEMP}/toolchain-clang-tidy-test.cpp"
            with open(clang_tidy_test_source, "w") as f:
                f.write("int f(int * a, int i) { return a[i++]; }\n")
            results.append(
                Result.from_commands_run(
                    name="Test clang-tidy",
                    command=(
                        f"set -o pipefail; {clang_tidy_versioned} --config-file={REPO_PATH}/.clang-tidy"
                        f" --warnings-as-errors='-*' --experimental-custom-checks"
                        f" {clang_tidy_test_source} -- | grep custom-inc-dec-in-expression"
                    ),
                )
            )
            res = results[-1].is_ok()

        # The executables link jemalloc, musl, zlib and zstd statically, and their licenses must ship with them
        if res:
            results.append(
                Result.from_commands_run(
                    name="Install licenses",
                    command=[
                        f"install -D -m 644 {JEMALLOC_SOURCE_DIR}/COPYING"
                        f" {STAGE2_INSTALL_DIR}/share/doc/jemalloc/COPYING",
                        f"cp -r {MUSL_SYSROOT}/share/doc/. {STAGE2_INSTALL_DIR}/share/doc/",
                    ],
                )
            )
            res = results[-1].is_ok()

        if res:
            output_path = f"{OUTPUT_DIR}/clang-pgo-bolt.tar.zst"
            results.append(
                Result.from_commands_run(
                    name="Package toolchain",
                    command=(
                        f"tar -C {STAGE2_INSTALL_DIR} -cf - ."
                        f" | zstd -T0 -19 -o {output_path}"
                    ),
                )
            )
            res = results[-1].is_ok()

        if res:
            file_size_mb = os.path.getsize(output_path) / (1024 * 1024)
            print(f"Toolchain archive size: {file_size_mb:.1f} MB")

    Result.create_from(results=results).complete_job()


if __name__ == "__main__":
    main()
