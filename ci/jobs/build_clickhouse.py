import argparse
import hashlib
import json
import os
import shlex
import shutil
import subprocess
from concurrent.futures import ThreadPoolExecutor

from ci.defs.defs import ArtifactConfigs, ArtifactNames, BuildTypes, ToolSet
from ci.jobs.scripts import clang_tidy_ast_ownership
from ci.jobs.scripts import clang_tidy_changed_files
from ci.jobs.scripts.clickhouse_version import CHVersion
from ci.jobs.scripts.job_hooks.build_master_head_hook import METRICS_AGENT_BUILDS
from ci.jobs.scripts import qemu_smoke
from ci.jobs.scripts import relocation_headroom
from ci.praktika.info import Info
from ci.praktika.result import Result
from ci.praktika.s3 import S3
from ci.praktika.settings import Settings
from ci.praktika.utils import MetaClasses, Shell, Utils

current_directory = Utils.cwd()
build_dir = f"{current_directory}/ci/tmp/build"
temp_dir = f"{current_directory}/ci/tmp"
repo_path_normalized = "/ClickHouse"
build_dir_normalized = f"{repo_path_normalized}/ci/tmp/build"

# -DENABLE_BUILD_PROFILING=1 (-ftime-trace) only in the release builds, whose profile build_profile_hook.py uploads.
BUILD_TYPE_TO_CMAKE = {
    BuildTypes.AMD_DEBUG: f"    cmake --debug-trycompile -DCMAKE_VERBOSE_MAKEFILE=1 -LA -DCMAKE_BUILD_TYPE=Debug -DENABLE_THINLTO=0 -DSANITIZE=          -DENABLE_CHECK_HEAVY_BUILDS=1 -DBUILD_STRIPPED_BINARY=1 -DENABLE_CLICKHOUSE_SELF_EXTRACTING=1 -DCMAKE_C_COMPILER={ToolSet.COMPILER_C} -DCMAKE_CXX_COMPILER={ToolSet.COMPILER_CPP} -DCOMPILER_CACHE={ToolSet.COMPILER_CACHE}        -DCMAKE_TOOLCHAIN_FILE={repo_path_normalized}/cmake/linux/toolchain-x86_64.cmake -DENABLE_BUILD_PROFILING=0 -DENABLE_TESTS=1 -DENABLE_LEXER_TEST=1 -DENABLE_UTILS=0 -DCMAKE_FIND_PACKAGE_NO_PACKAGE_REGISTRY=ON -DCMAKE_INSTALL_PREFIX=/usr -DENABLE_BUZZHOUSE=1",
    BuildTypes.AMD_RELEASE: f"  cmake --debug-trycompile -DCMAKE_VERBOSE_MAKEFILE=1 -LA -DCMAKE_BUILD_TYPE=None  -DENABLE_THINLTO=1 -DSANITIZE=          -DENABLE_CHECK_HEAVY_BUILDS=1 -DBUILD_STRIPPED_BINARY=1 -DENABLE_CLICKHOUSE_SELF_EXTRACTING=1 -DCMAKE_C_COMPILER={ToolSet.COMPILER_C} -DCMAKE_CXX_COMPILER={ToolSet.COMPILER_CPP} -DCOMPILER_CACHE={ToolSet.COMPILER_CACHE}        -DCMAKE_TOOLCHAIN_FILE={repo_path_normalized}/cmake/linux/toolchain-x86_64.cmake -DENABLE_BUILD_PROFILING=1 -DENABLE_TESTS=0 -DENABLE_LEXER_TEST=0 -DENABLE_UTILS=0 -DCMAKE_FIND_PACKAGE_NO_PACKAGE_REGISTRY=ON -DCMAKE_INSTALL_PREFIX=/usr -DENABLE_STARTUP_SYMBOL_ORDER_TRACING=1 -DSPLIT_DEBUG_SYMBOLS=ON -DSYMBOL_SECTIONS=both",
    BuildTypes.AMD_BINARY: f"   cmake --debug-trycompile -DCMAKE_VERBOSE_MAKEFILE=1 -LA -DCMAKE_BUILD_TYPE=None  -DENABLE_THINLTO=0 -DSANITIZE=          -DENABLE_CHECK_HEAVY_BUILDS=1 -DBUILD_STRIPPED_BINARY=1 -DENABLE_CLICKHOUSE_SELF_EXTRACTING=1 -DCMAKE_C_COMPILER={ToolSet.COMPILER_C} -DCMAKE_CXX_COMPILER={ToolSet.COMPILER_CPP} -DCOMPILER_CACHE={ToolSet.COMPILER_CACHE}        -DCMAKE_TOOLCHAIN_FILE={repo_path_normalized}/cmake/linux/toolchain-x86_64.cmake -DENABLE_BUILD_PROFILING=0 -DENABLE_TESTS=0 -DENABLE_LEXER_TEST=0 -DENABLE_UTILS=0 -DCMAKE_FIND_PACKAGE_NO_PACKAGE_REGISTRY=ON",
    BuildTypes.AMD_ASAN_UBSAN: f"  cmake --debug-trycompile -DCMAKE_VERBOSE_MAKEFILE=1 -LA -DCMAKE_BUILD_TYPE=None  -DENABLE_THINLTO=0 -DSANITIZE=address,undefined -DENABLE_CHECK_HEAVY_BUILDS=1 -DBUILD_STRIPPED_BINARY=1 -DENABLE_CLICKHOUSE_SELF_EXTRACTING=1 -DCMAKE_C_COMPILER={ToolSet.COMPILER_C} -DCMAKE_CXX_COMPILER={ToolSet.COMPILER_CPP} -DCOMPILER_CACHE={ToolSet.COMPILER_CACHE}        -DCMAKE_TOOLCHAIN_FILE={repo_path_normalized}/cmake/linux/toolchain-x86_64.cmake -DENABLE_BUILD_PROFILING=0 -DENABLE_TESTS=1 -DENABLE_LEXER_TEST=1 -DENABLE_UTILS=0 -DCMAKE_FIND_PACKAGE_NO_PACKAGE_REGISTRY=ON -DCMAKE_INSTALL_PREFIX=/usr -DENABLE_BUZZHOUSE=1",
    BuildTypes.AMD_TSAN: f"     cmake --debug-trycompile -DCMAKE_VERBOSE_MAKEFILE=1 -LA -DCMAKE_BUILD_TYPE=None  -DENABLE_THINLTO=0 -DSANITIZE=thread    -DENABLE_CHECK_HEAVY_BUILDS=1 -DBUILD_STRIPPED_BINARY=1 -DENABLE_CLICKHOUSE_SELF_EXTRACTING=1 -DCMAKE_C_COMPILER={ToolSet.COMPILER_C} -DCMAKE_CXX_COMPILER={ToolSet.COMPILER_CPP} -DCOMPILER_CACHE={ToolSet.COMPILER_CACHE}        -DCMAKE_TOOLCHAIN_FILE={repo_path_normalized}/cmake/linux/toolchain-x86_64.cmake -DENABLE_BUILD_PROFILING=0 -DENABLE_TESTS=1 -DENABLE_LEXER_TEST=1 -DENABLE_UTILS=0 -DCMAKE_FIND_PACKAGE_NO_PACKAGE_REGISTRY=ON -DCMAKE_INSTALL_PREFIX=/usr -DENABLE_BUZZHOUSE=1",
    BuildTypes.AMD_MSAN: f"     cmake --debug-trycompile -DCMAKE_VERBOSE_MAKEFILE=1 -LA -DCMAKE_BUILD_TYPE=None  -DENABLE_THINLTO=0 -DSANITIZE=memory    -DENABLE_CHECK_HEAVY_BUILDS=1 -DBUILD_STRIPPED_BINARY=1 -DENABLE_CLICKHOUSE_SELF_EXTRACTING=1 -DCMAKE_C_COMPILER={ToolSet.COMPILER_C} -DCMAKE_CXX_COMPILER={ToolSet.COMPILER_CPP} -DCOMPILER_CACHE={ToolSet.COMPILER_CACHE}        -DCMAKE_TOOLCHAIN_FILE={repo_path_normalized}/cmake/linux/toolchain-x86_64.cmake -DENABLE_BUILD_PROFILING=0 -DENABLE_TESTS=1 -DENABLE_LEXER_TEST=1 -DENABLE_UTILS=0 -DCMAKE_FIND_PACKAGE_NO_PACKAGE_REGISTRY=ON -DCMAKE_INSTALL_PREFIX=/usr -DENABLE_BUZZHOUSE=1",
    BuildTypes.ARM_RELEASE: f"  cmake --debug-trycompile -DCMAKE_VERBOSE_MAKEFILE=1 -LA -DCMAKE_BUILD_TYPE=None  -DENABLE_THINLTO=1 -DSANITIZE=          -DENABLE_CHECK_HEAVY_BUILDS=1 -DBUILD_STRIPPED_BINARY=1 -DENABLE_CLICKHOUSE_SELF_EXTRACTING=1 -DCMAKE_C_COMPILER={ToolSet.COMPILER_C} -DCMAKE_CXX_COMPILER={ToolSet.COMPILER_CPP} -DCOMPILER_CACHE={ToolSet.COMPILER_CACHE}        -DCMAKE_TOOLCHAIN_FILE={repo_path_normalized}/cmake/linux/toolchain-aarch64.cmake -DENABLE_BUILD_PROFILING=1 -DENABLE_TESTS=0 -DENABLE_LEXER_TEST=0 -DENABLE_UTILS=0 -DCMAKE_FIND_PACKAGE_NO_PACKAGE_REGISTRY=ON -DCMAKE_INSTALL_PREFIX=/usr -DENABLE_STARTUP_SYMBOL_ORDER_TRACING=1 -DSPLIT_DEBUG_SYMBOLS=ON -DSYMBOL_SECTIONS=both",
    BuildTypes.ARM_ASAN_UBSAN: f"  cmake --debug-trycompile -DCMAKE_VERBOSE_MAKEFILE=1 -LA -DCMAKE_BUILD_TYPE=None  -DENABLE_THINLTO=0 -DSANITIZE=address,undefined -DENABLE_CHECK_HEAVY_BUILDS=1 -DBUILD_STRIPPED_BINARY=1 -DENABLE_CLICKHOUSE_SELF_EXTRACTING=1 -DCMAKE_C_COMPILER={ToolSet.COMPILER_C} -DCMAKE_CXX_COMPILER={ToolSet.COMPILER_CPP} -DCOMPILER_CACHE={ToolSet.COMPILER_CACHE}        -DCMAKE_TOOLCHAIN_FILE={repo_path_normalized}/cmake/linux/toolchain-aarch64.cmake -DENABLE_BUILD_PROFILING=0 -DENABLE_TESTS=1 -DENABLE_LEXER_TEST=1 -DENABLE_UTILS=0 -DCMAKE_FIND_PACKAGE_NO_PACKAGE_REGISTRY=ON -DCMAKE_INSTALL_PREFIX=/usr -DENABLE_BUZZHOUSE=1",
    BuildTypes.ARM_DEBUG: f"    cmake --debug-trycompile -DCMAKE_VERBOSE_MAKEFILE=1 -LA -DCMAKE_BUILD_TYPE=Debug -DENABLE_THINLTO=0 -DSANITIZE=          -DENABLE_CHECK_HEAVY_BUILDS=1 -DBUILD_STRIPPED_BINARY=1 -DENABLE_CLICKHOUSE_SELF_EXTRACTING=1 -DCMAKE_C_COMPILER={ToolSet.COMPILER_C} -DCMAKE_CXX_COMPILER={ToolSet.COMPILER_CPP} -DCOMPILER_CACHE={ToolSet.COMPILER_CACHE}        -DCMAKE_TOOLCHAIN_FILE={repo_path_normalized}/cmake/linux/toolchain-aarch64.cmake -DENABLE_BUILD_PROFILING=0 -DENABLE_TESTS=1 -DENABLE_LEXER_TEST=1 -DENABLE_UTILS=0 -DCMAKE_FIND_PACKAGE_NO_PACKAGE_REGISTRY=ON -DCMAKE_INSTALL_PREFIX=/usr -DENABLE_BUZZHOUSE=1",
    BuildTypes.ARM_TSAN: f"     cmake --debug-trycompile -DCMAKE_VERBOSE_MAKEFILE=1 -LA -DCMAKE_BUILD_TYPE=None  -DENABLE_THINLTO=0 -DSANITIZE=thread    -DENABLE_CHECK_HEAVY_BUILDS=1 -DBUILD_STRIPPED_BINARY=1 -DENABLE_CLICKHOUSE_SELF_EXTRACTING=1 -DCMAKE_C_COMPILER={ToolSet.COMPILER_C} -DCMAKE_CXX_COMPILER={ToolSet.COMPILER_CPP} -DCOMPILER_CACHE={ToolSet.COMPILER_CACHE}        -DCMAKE_TOOLCHAIN_FILE={repo_path_normalized}/cmake/linux/toolchain-aarch64.cmake -DENABLE_BUILD_PROFILING=0 -DENABLE_TESTS=1 -DENABLE_LEXER_TEST=1 -DENABLE_UTILS=0 -DCMAKE_FIND_PACKAGE_NO_PACKAGE_REGISTRY=ON -DCMAKE_INSTALL_PREFIX=/usr",
    BuildTypes.ARM_MSAN: f"     cmake --debug-trycompile -DCMAKE_VERBOSE_MAKEFILE=1 -LA -DCMAKE_BUILD_TYPE=None  -DENABLE_THINLTO=0 -DSANITIZE=memory    -DENABLE_CHECK_HEAVY_BUILDS=1 -DBUILD_STRIPPED_BINARY=1 -DENABLE_CLICKHOUSE_SELF_EXTRACTING=1 -DCMAKE_C_COMPILER={ToolSet.COMPILER_C} -DCMAKE_CXX_COMPILER={ToolSet.COMPILER_CPP} -DCOMPILER_CACHE={ToolSet.COMPILER_CACHE}        -DCMAKE_TOOLCHAIN_FILE={repo_path_normalized}/cmake/linux/toolchain-aarch64.cmake -DENABLE_BUILD_PROFILING=0 -DENABLE_TESTS=1 -DENABLE_LEXER_TEST=1 -DENABLE_UTILS=0 -DCMAKE_FIND_PACKAGE_NO_PACKAGE_REGISTRY=ON -DCMAKE_INSTALL_PREFIX=/usr -DENABLE_BUZZHOUSE=1",
    BuildTypes.LLVM_COVERAGE_BUILD: f" cmake --debug-trycompile -DCMAKE_VERBOSE_MAKEFILE=1 -LA -DCMAKE_BUILD_TYPE=None  -DENABLE_THINLTO=0 -DSANITIZE=          -DENABLE_CHECK_HEAVY_BUILDS=1 -DBUILD_STRIPPED_BINARY=1 -DENABLE_CLICKHOUSE_SELF_EXTRACTING=1 -DCMAKE_C_COMPILER={ToolSet.COMPILER_C} -DCMAKE_CXX_COMPILER={ToolSet.COMPILER_CPP} -DCOMPILER_CACHE={ToolSet.COMPILER_CACHE} -DENABLE_BUILD_PROFILING=0 -DENABLE_TESTS=1 -DENABLE_LEXER_TEST=0 -DENABLE_UTILS=0 -DCMAKE_FIND_PACKAGE_NO_PACKAGE_REGISTRY=ON -DCMAKE_INSTALL_PREFIX=/usr -DWITH_COVERAGE=ON",
    BuildTypes.PER_TEST_COVERAGE: f" cmake --debug-trycompile -DCMAKE_VERBOSE_MAKEFILE=1 -LA -DCMAKE_BUILD_TYPE=None  -DENABLE_THINLTO=0 -DSANITIZE=          -DENABLE_CHECK_HEAVY_BUILDS=1 -DBUILD_STRIPPED_BINARY=1 -DENABLE_CLICKHOUSE_SELF_EXTRACTING=1 -DCMAKE_C_COMPILER={ToolSet.COMPILER_C} -DCMAKE_CXX_COMPILER={ToolSet.COMPILER_CPP} -DCOMPILER_CACHE={ToolSet.COMPILER_CACHE} -DENABLE_BUILD_PROFILING=0 -DENABLE_TESTS=1 -DENABLE_LEXER_TEST=0 -DENABLE_UTILS=0 -DCMAKE_FIND_PACKAGE_NO_PACKAGE_REGISTRY=ON -DCMAKE_INSTALL_PREFIX=/usr -DWITH_COVERAGE=ON -DWITH_COVERAGE_DEPTH=ON",
    BuildTypes.AMD_COVERAGE: f" cmake --debug-trycompile -DCMAKE_VERBOSE_MAKEFILE=1 -LA -DCMAKE_BUILD_TYPE=None  -DENABLE_THINLTO=0 -DSANITIZE=          -DENABLE_CHECK_HEAVY_BUILDS=1 -DBUILD_STRIPPED_BINARY=1 -DENABLE_CLICKHOUSE_SELF_EXTRACTING=1 -DCMAKE_C_COMPILER={ToolSet.COMPILER_C} -DCMAKE_CXX_COMPILER={ToolSet.COMPILER_CPP} -DCOMPILER_CACHE={ToolSet.COMPILER_CACHE}        -DCMAKE_TOOLCHAIN_FILE={repo_path_normalized}/cmake/linux/toolchain-x86_64.cmake -DENABLE_BUILD_PROFILING=0 -DENABLE_TESTS=0 -DENABLE_LEXER_TEST=0 -DENABLE_UTILS=0 -DCMAKE_FIND_PACKAGE_NO_PACKAGE_REGISTRY=ON -DCMAKE_INSTALL_PREFIX=/usr -DSANITIZE_COVERAGE=1",
    BuildTypes.ARM_BINARY: f"   cmake --debug-trycompile -DCMAKE_VERBOSE_MAKEFILE=1 -LA -DCMAKE_BUILD_TYPE=None  -DENABLE_THINLTO=0 -DSANITIZE=          -DENABLE_CHECK_HEAVY_BUILDS=1 -DBUILD_STRIPPED_BINARY=1 -DENABLE_CLICKHOUSE_SELF_EXTRACTING=1 -DCMAKE_C_COMPILER={ToolSet.COMPILER_C} -DCMAKE_CXX_COMPILER={ToolSet.COMPILER_CPP} -DCOMPILER_CACHE={ToolSet.COMPILER_CACHE}        -DCMAKE_TOOLCHAIN_FILE={repo_path_normalized}/cmake/linux/toolchain-aarch64.cmake -DENABLE_BUILD_PROFILING=0 -DENABLE_TESTS=0 -DENABLE_LEXER_TEST=0 -DENABLE_UTILS=0 -DCMAKE_FIND_PACKAGE_NO_PACKAGE_REGISTRY=ON",
    BuildTypes.AMD_CFI: f"    cmake --debug-trycompile -DCMAKE_VERBOSE_MAKEFILE=1 -LA -DCMAKE_BUILD_TYPE=None  -DENABLE_THINLTO=1 -DSANITIZE=          -DENABLE_CFI=1 -DENABLE_CFI_DIAGNOSTICS=1 -DENABLE_XRAY=0 -DSPLIT_DEBUG_SYMBOLS=ON -DENABLE_CHECK_HEAVY_BUILDS=1 -DBUILD_STRIPPED_BINARY=1 -DENABLE_CLICKHOUSE_SELF_EXTRACTING=1 -DCMAKE_C_COMPILER={ToolSet.COMPILER_C} -DCMAKE_CXX_COMPILER={ToolSet.COMPILER_CPP} -DCOMPILER_CACHE={ToolSet.COMPILER_CACHE}        -DCMAKE_TOOLCHAIN_FILE={repo_path_normalized}/cmake/linux/toolchain-x86_64.cmake -DENABLE_BUILD_PROFILING=0 -DENABLE_TESTS=0 -DENABLE_LEXER_TEST=0 -DENABLE_UTILS=0 -DCMAKE_FIND_PACKAGE_NO_PACKAGE_REGISTRY=ON -DCMAKE_INSTALL_PREFIX=/usr",
    BuildTypes.AMD_TIDY: f"     cmake --debug-trycompile -DCMAKE_VERBOSE_MAKEFILE=1 -LA -DCMAKE_BUILD_TYPE=Debug -DENABLE_THINLTO=0 -DSANITIZE=          -DENABLE_CHECK_HEAVY_BUILDS=1 -DBUILD_STRIPPED_BINARY=1 -DENABLE_CLICKHOUSE_SELF_EXTRACTING=1 -DCMAKE_C_COMPILER={ToolSet.COMPILER_C} -DCMAKE_CXX_COMPILER={ToolSet.COMPILER_CPP} -DCOMPILER_CACHE={ToolSet.COMPILER_CACHE_LEGACY} -DCMAKE_TOOLCHAIN_FILE={repo_path_normalized}/cmake/linux/toolchain-x86_64.cmake -DENABLE_BUILD_PROFILING=0 -DENABLE_TESTS=1 -DENABLE_LEXER_TEST=1 -DENABLE_UTILS=1 -DCMAKE_FIND_PACKAGE_NO_PACKAGE_REGISTRY=ON -DENABLE_CLANG_TIDY=1 -DENABLE_EXAMPLES=1 -DENABLE_BUZZHOUSE=1",
    BuildTypes.ARM_TIDY: f"     cmake --debug-trycompile -DCMAKE_VERBOSE_MAKEFILE=1 -LA -DCMAKE_BUILD_TYPE=Debug -DENABLE_THINLTO=0 -DSANITIZE=          -DENABLE_CHECK_HEAVY_BUILDS=1 -DBUILD_STRIPPED_BINARY=1 -DENABLE_CLICKHOUSE_SELF_EXTRACTING=1 -DCMAKE_C_COMPILER={ToolSet.COMPILER_C} -DCMAKE_CXX_COMPILER={ToolSet.COMPILER_CPP} -DCOMPILER_CACHE={ToolSet.COMPILER_CACHE_LEGACY} -DCMAKE_TOOLCHAIN_FILE={repo_path_normalized}/cmake/linux/toolchain-aarch64.cmake -DENABLE_BUILD_PROFILING=0 -DENABLE_TESTS=1 -DENABLE_LEXER_TEST=1 -DENABLE_UTILS=1 -DCMAKE_FIND_PACKAGE_NO_PACKAGE_REGISTRY=ON -DENABLE_CLANG_TIDY=1 -DENABLE_EXAMPLES=1 -DENABLE_BUZZHOUSE=1",
    BuildTypes.AMD_DARWIN: f"   cmake --debug-trycompile -DCMAKE_VERBOSE_MAKEFILE=1 -LA -DCMAKE_BUILD_TYPE=None  -DENABLE_THINLTO=0 -DSANITIZE=          -DENABLE_CHECK_HEAVY_BUILDS=1 -DBUILD_STRIPPED_BINARY=1 -DENABLE_CLICKHOUSE_SELF_EXTRACTING=1 -DCMAKE_C_COMPILER={ToolSet.COMPILER_C} -DCMAKE_CXX_COMPILER={ToolSet.COMPILER_CPP} -DCOMPILER_CACHE={ToolSet.COMPILER_CACHE_LEGACY} -DCMAKE_TOOLCHAIN_FILE={repo_path_normalized}/cmake/darwin/toolchain-x86_64.cmake -DENABLE_BUILD_PROFILING=0 -DENABLE_TESTS=0 -DENABLE_LEXER_TEST=0 -DENABLE_UTILS=0 -DCMAKE_FIND_PACKAGE_NO_PACKAGE_REGISTRY=ON -DCMAKE_AR:FILEPATH=/cctools/bin/x86_64-apple-darwin-ar -DCMAKE_INSTALL_NAME_TOOL=/cctools/bin/x86_64-apple-darwin-install_name_tool -DCMAKE_RANLIB:FILEPATH=/cctools/bin/x86_64-apple-darwin-ranlib -DLINKER_NAME=/cctools/bin/x86_64-apple-darwin-ld",
    BuildTypes.ARM_DARWIN: f"   cmake --debug-trycompile -DCMAKE_VERBOSE_MAKEFILE=1 -LA -DCMAKE_BUILD_TYPE=None  -DENABLE_THINLTO=0 -DSANITIZE=          -DENABLE_CHECK_HEAVY_BUILDS=1 -DBUILD_STRIPPED_BINARY=1 -DENABLE_CLICKHOUSE_SELF_EXTRACTING=1 -DCMAKE_C_COMPILER={ToolSet.COMPILER_C} -DCMAKE_CXX_COMPILER={ToolSet.COMPILER_CPP} -DCOMPILER_CACHE={ToolSet.COMPILER_CACHE_LEGACY} -DCMAKE_TOOLCHAIN_FILE={repo_path_normalized}/cmake/darwin/toolchain-aarch64.cmake -DENABLE_BUILD_PROFILING=0 -DENABLE_TESTS=1 -DENABLE_LEXER_TEST=0 -DENABLE_UTILS=0 -DCMAKE_FIND_PACKAGE_NO_PACKAGE_REGISTRY=ON -DCMAKE_AR:FILEPATH=/cctools/bin/aarch64-apple-darwin-ar -DCMAKE_INSTALL_NAME_TOOL=/cctools/bin/aarch64-apple-darwin-install_name_tool -DCMAKE_RANLIB:FILEPATH=/cctools/bin/aarch64-apple-darwin-ranlib -DLINKER_NAME=/cctools/bin/aarch64-apple-darwin-ld",
    BuildTypes.AMD_WINDOWS: f"  cmake --debug-trycompile -DCMAKE_VERBOSE_MAKEFILE=1 -LA -DCMAKE_BUILD_TYPE=None  -DENABLE_THINLTO=0 -DSANITIZE=          -DENABLE_CHECK_HEAVY_BUILDS=1 -DBUILD_STRIPPED_BINARY=1 -DENABLE_CLICKHOUSE_SELF_EXTRACTING=1 -DCMAKE_C_COMPILER={ToolSet.COMPILER_C} -DCMAKE_CXX_COMPILER={ToolSet.COMPILER_CPP} -DCOMPILER_CACHE={ToolSet.COMPILER_CACHE_LEGACY} -DCMAKE_TOOLCHAIN_FILE={repo_path_normalized}/cmake/windows/toolchain-x86_64.cmake -DENABLE_BUILD_PROFILING=0 -DENABLE_LIBRARIES=OFF -DENABLE_PARQUET=ON -DENABLE_AVRO=ON -DENABLE_BROTLI=ON -DENABLE_BZIP2=ON -DENABLE_RUST=ON -DENABLE_VORTEX=ON -DENABLE_TESTS=0 -DENABLE_LEXER_TEST=0 -DENABLE_UTILS=0 -DENABLE_CLICKHOUSE_ALL=0 -DCMAKE_FIND_PACKAGE_NO_PACKAGE_REGISTRY=ON",
    BuildTypes.ARM_V80COMPAT: f"cmake --debug-trycompile -DCMAKE_VERBOSE_MAKEFILE=1 -LA -DCMAKE_BUILD_TYPE=None  -DENABLE_THINLTO=0 -DSANITIZE=          -DENABLE_CHECK_HEAVY_BUILDS=1 -DBUILD_STRIPPED_BINARY=1 -DENABLE_CLICKHOUSE_SELF_EXTRACTING=1 -DCMAKE_C_COMPILER={ToolSet.COMPILER_C} -DCMAKE_CXX_COMPILER={ToolSet.COMPILER_CPP} -DCOMPILER_CACHE={ToolSet.COMPILER_CACHE}        -DCMAKE_TOOLCHAIN_FILE={repo_path_normalized}/cmake/linux/toolchain-aarch64.cmake -DNO_ARMV81_OR_HIGHER=1 -DENABLE_BUILD_PROFILING=0 -DENABLE_TESTS=0 -DENABLE_LEXER_TEST=0 -DENABLE_UTILS=0 -DCMAKE_FIND_PACKAGE_NO_PACKAGE_REGISTRY=ON",
    BuildTypes.AMD_FREEBSD: f"  cmake --debug-trycompile -DCMAKE_VERBOSE_MAKEFILE=1 -LA -DCMAKE_BUILD_TYPE=None  -DENABLE_THINLTO=0 -DSANITIZE=          -DENABLE_CHECK_HEAVY_BUILDS=1 -DBUILD_STRIPPED_BINARY=1 -DENABLE_CLICKHOUSE_SELF_EXTRACTING=1 -DCMAKE_C_COMPILER={ToolSet.COMPILER_C} -DCMAKE_CXX_COMPILER={ToolSet.COMPILER_CPP} -DCOMPILER_CACHE={ToolSet.COMPILER_CACHE_LEGACY} -DCMAKE_TOOLCHAIN_FILE={repo_path_normalized}/cmake/freebsd/toolchain-x86_64.cmake -DENABLE_BUILD_PROFILING=0 -DENABLE_TESTS=0 -DENABLE_LEXER_TEST=0 -DENABLE_UTILS=0 -DCMAKE_FIND_PACKAGE_NO_PACKAGE_REGISTRY=ON",
    BuildTypes.AMD_ILLUMOS: f"  cmake --debug-trycompile -DCMAKE_VERBOSE_MAKEFILE=1 -LA -DCMAKE_BUILD_TYPE=None  -DENABLE_THINLTO=0 -DSANITIZE=          -DENABLE_CHECK_HEAVY_BUILDS=1 -DBUILD_STRIPPED_BINARY=1 -DSPLIT_DEBUG_SYMBOLS=ON -DENABLE_CLICKHOUSE_SELF_EXTRACTING=1 -DCMAKE_C_COMPILER={ToolSet.COMPILER_C} -DCMAKE_CXX_COMPILER={ToolSet.COMPILER_CPP} -DCOMPILER_CACHE={ToolSet.COMPILER_CACHE_LEGACY} -DCMAKE_TOOLCHAIN_FILE={repo_path_normalized}/cmake/sunos/toolchain-x86_64.cmake -DENABLE_BUILD_PROFILING=0 -DENABLE_TESTS=0 -DENABLE_LEXER_TEST=0 -DENABLE_UTILS=0 -DCMAKE_FIND_PACKAGE_NO_PACKAGE_REGISTRY=ON",
    BuildTypes.PPC64LE: f"      cmake --debug-trycompile -DCMAKE_VERBOSE_MAKEFILE=1 -LA -DCMAKE_BUILD_TYPE=None  -DENABLE_THINLTO=0 -DSANITIZE=          -DENABLE_CHECK_HEAVY_BUILDS=1 -DBUILD_STRIPPED_BINARY=1 -DENABLE_CLICKHOUSE_SELF_EXTRACTING=1 -DCMAKE_C_COMPILER={ToolSet.COMPILER_C} -DCMAKE_CXX_COMPILER={ToolSet.COMPILER_CPP} -DCOMPILER_CACHE={ToolSet.COMPILER_CACHE_LEGACY} -DCMAKE_TOOLCHAIN_FILE={repo_path_normalized}/cmake/linux/toolchain-ppc64le.cmake -DENABLE_BUILD_PROFILING=0 -DENABLE_TESTS=0 -DENABLE_LEXER_TEST=0 -DENABLE_UTILS=0 -DCMAKE_FIND_PACKAGE_NO_PACKAGE_REGISTRY=ON",
    BuildTypes.AMD_COMPAT: f"   cmake --debug-trycompile -DCMAKE_VERBOSE_MAKEFILE=1 -LA -DCMAKE_BUILD_TYPE=None  -DENABLE_THINLTO=0 -DSANITIZE=          -DENABLE_CHECK_HEAVY_BUILDS=1 -DBUILD_STRIPPED_BINARY=1 -DENABLE_CLICKHOUSE_SELF_EXTRACTING=1 -DCMAKE_C_COMPILER={ToolSet.COMPILER_C} -DCMAKE_CXX_COMPILER={ToolSet.COMPILER_CPP} -DCOMPILER_CACHE={ToolSet.COMPILER_CACHE}        -DCMAKE_TOOLCHAIN_FILE={repo_path_normalized}/cmake/linux/toolchain-x86_64.cmake -DENABLE_BUILD_PROFILING=0 -DENABLE_TESTS=0 -DENABLE_LEXER_TEST=0 -DENABLE_UTILS=0 -DCMAKE_FIND_PACKAGE_NO_PACKAGE_REGISTRY=ON -DX86_ARCH_LEVEL=1",
    BuildTypes.RISCV64: f"      cmake --debug-trycompile -DCMAKE_VERBOSE_MAKEFILE=1 -LA -DCMAKE_BUILD_TYPE=None  -DENABLE_THINLTO=0 -DSANITIZE=          -DENABLE_CHECK_HEAVY_BUILDS=1 -DBUILD_STRIPPED_BINARY=1 -DENABLE_CLICKHOUSE_SELF_EXTRACTING=1 -DCMAKE_C_COMPILER={ToolSet.COMPILER_C} -DCMAKE_CXX_COMPILER={ToolSet.COMPILER_CPP} -DCOMPILER_CACHE={ToolSet.COMPILER_CACHE_LEGACY} -DCMAKE_TOOLCHAIN_FILE={repo_path_normalized}/cmake/linux/toolchain-riscv64.cmake -DENABLE_BUILD_PROFILING=0 -DENABLE_TESTS=0 -DENABLE_LEXER_TEST=0 -DENABLE_UTILS=0 -DCMAKE_FIND_PACKAGE_NO_PACKAGE_REGISTRY=ON",
    BuildTypes.S390X: f"        cmake --debug-trycompile -DCMAKE_VERBOSE_MAKEFILE=1 -LA -DCMAKE_BUILD_TYPE=None  -DENABLE_THINLTO=0 -DSANITIZE=          -DENABLE_CHECK_HEAVY_BUILDS=1 -DBUILD_STRIPPED_BINARY=1 -DENABLE_CLICKHOUSE_SELF_EXTRACTING=1 -DCMAKE_C_COMPILER={ToolSet.COMPILER_C} -DCMAKE_CXX_COMPILER={ToolSet.COMPILER_CPP} -DCOMPILER_CACHE={ToolSet.COMPILER_CACHE_LEGACY} -DCMAKE_TOOLCHAIN_FILE={repo_path_normalized}/cmake/linux/toolchain-s390x.cmake -DENABLE_BUILD_PROFILING=0 -DENABLE_TESTS=0 -DENABLE_LEXER_TEST=0 -DENABLE_UTILS=0 -DCMAKE_FIND_PACKAGE_NO_PACKAGE_REGISTRY=ON",
    BuildTypes.LOONGARCH64: f"  cmake --debug-trycompile -DCMAKE_VERBOSE_MAKEFILE=1 -LA -DCMAKE_BUILD_TYPE=None  -DENABLE_THINLTO=0 -DSANITIZE=          -DENABLE_CHECK_HEAVY_BUILDS=1 -DBUILD_STRIPPED_BINARY=1 -DENABLE_CLICKHOUSE_SELF_EXTRACTING=1 -DCMAKE_C_COMPILER={ToolSet.COMPILER_C} -DCMAKE_CXX_COMPILER={ToolSet.COMPILER_CPP} -DCOMPILER_CACHE={ToolSet.COMPILER_CACHE_LEGACY} -DCMAKE_TOOLCHAIN_FILE={repo_path_normalized}/cmake/linux/toolchain-loongarch64.cmake -DENABLE_BUILD_PROFILING=0 -DENABLE_BUZZHOUSE=1",
    # WebAssembly, through the Emscripten toolchain: `emcmake` points CMAKE_TOOLCHAIN_FILE at
    # Emscripten's own toolchain file, which supplies `emcc`/`em++`, so no compiler is passed
    # here. `emcc` is a Python driver that sccache cannot wrap, so CMake gets no compiler launcher;
    # the build runs emcc's clang through sccache with `EM_COMPILER_WRAPPER` instead (see `main`).
    BuildTypes.WASM64: f"       emcmake cmake --debug-trycompile -DCMAKE_VERBOSE_MAKEFILE=1 -LA -DCMAKE_BUILD_TYPE=None  -DENABLE_THINLTO=0 -DSANITIZE=          -DCOMPILER_CACHE=disabled -DENABLE_BUILD_PROFILING=0 -DENABLE_TESTS=0 -DENABLE_LEXER_TEST=0 -DENABLE_UTILS=0 -DCMAKE_FIND_PACKAGE_NO_PACKAGE_REGISTRY=ON",
    BuildTypes.ARM_FUZZERS: f"  cmake --debug-trycompile -DCMAKE_VERBOSE_MAKEFILE=1 -LA -DCMAKE_BUILD_TYPE=None  -DENABLE_THINLTO=0 -DSANITIZE=address,undefined -DENABLE_CHECK_HEAVY_BUILDS=1 -DBUILD_STRIPPED_BINARY=1 -DENABLE_CLICKHOUSE_SELF_EXTRACTING=1 -DCMAKE_C_COMPILER={ToolSet.COMPILER_C} -DCMAKE_CXX_COMPILER={ToolSet.COMPILER_CPP} -DCOMPILER_CACHE={ToolSet.COMPILER_CACHE}        -DCMAKE_TOOLCHAIN_FILE={repo_path_normalized}/cmake/linux/toolchain-aarch64.cmake -DENABLE_BUILD_PROFILING=0 -DENABLE_TESTS=0 -DENABLE_UTILS=0 -DCMAKE_FIND_PACKAGE_NO_PACKAGE_REGISTRY=ON -DENABLE_FUZZING=1 -DENABLE_PROTOBUF=1 -DENABLE_BUZZHOUSE=0 -DPARALLEL_LINK_JOBS=2 -DFUZZERS_SINGLE_BINARY=1",  # TODO: fix build with -DSANITIZE_COVERAGE=1
}

# The performance reference builds (MasterCI only) build master exactly like a
# PR build of their release build type: the same cmake configuration, the PR
# options of `flavor_cmake_options` and the same PGO/BOLT. They compile every
# object, link only the server binary, publish their ThinLTO cache for the PR
# builds and are not packaged.
PERFORMANCE_REFERENCE_TO_RELEASE = {
    BuildTypes.AMD_RELEASE_PERFORMANCE_REFERENCE: BuildTypes.AMD_RELEASE,
    BuildTypes.ARM_RELEASE_PERFORMANCE_REFERENCE: BuildTypes.ARM_RELEASE,
}
for _reference_type, _release_type in PERFORMANCE_REFERENCE_TO_RELEASE.items():
    BUILD_TYPE_TO_CMAKE[_reference_type] = BUILD_TYPE_TO_CMAKE[_release_type]


def flavor_cmake_options(cmake_cmd, official, is_private):
    """The cmake options in which an official build differs from a PR build of the same build type."""
    if official:
        return " -DCLICKHOUSE_OFFICIAL_BUILD=1"
    # Without debug info the ThinLTO link is much faster. Private PR builds keep
    # it to allow deploying to staging.
    if not is_private and "ENABLE_THINLTO=1" in cmake_cmd:
        options = " -DDISABLE_ALL_DEBUG_SYMBOLS=1"
        # Of these builds, build_profile_hook.py uploads the time traces only for Arm.
        if "toolchain-x86_64" in cmake_cmd:
            options += " -DENABLE_BUILD_PROFILING=0"
        return options
    return ""

# The limited clang-tidy check (merge queue) uses the full tidy build's cmake
# configuration verbatim - that is what makes the diagnostics it reports the same
# ones the full check would report. It differs only in what happens in place of
# the build: see the `ARM_TIDY_CHANGED_FILES` branch below and
# ci/jobs/scripts/clang_tidy_changed_files.py.
BUILD_TYPE_TO_CMAKE[BuildTypes.ARM_TIDY_CHANGED_FILES] = BUILD_TYPE_TO_CMAKE[
    BuildTypes.ARM_TIDY
]
# So do the checks of the fields of AST classes: they analyze the translation
# units as the tidy build compiles them. See the `ARM_TIDY_AST_OWNERSHIP` branch
# below and ci/jobs/scripts/clang_tidy_ast_ownership.py.
BUILD_TYPE_TO_CMAKE[BuildTypes.ARM_TIDY_AST_OWNERSHIP] = BUILD_TYPE_TO_CMAKE[
    BuildTypes.ARM_TIDY
]

# Only the release builds are packaged: their packages are what gets published, and what
# the `Install packages` and `Compatibility check` jobs install. The debug, sanitizer and
# CFI builds are consumed as the plain `clickhouse` binary, which every build uploads
# anyway, so packaging them would only spend build time and storage.
# TODO: for legacy packaging script - remove
BUILD_TYPE_TO_DEB_PACKAGE_TYPE = {
    BuildTypes.AMD_RELEASE: "release",
    BuildTypes.ARM_RELEASE: "release",
}

PACKAGE_ARTIFACTS = {
    a.name for a in ArtifactConfigs.clickhouse_debians + ArtifactConfigs.clickhouse_rpms + ArtifactConfigs.clickhouse_tgzs
}


def provides_packages(job_config):
    # A run without a job config (e.g. a manual one) builds the packages.
    provides = (job_config or {}).get("provides")
    return not isinstance(provides, list) or bool(PACKAGE_ARTIFACTS.intersection(provides))


# Outputs that nothing reads after a CI build: the artifacts of these builds are
# `programs/self-extracting/clickhouse`, the packages and `unit_tests_dbms` (see `ci/defs/`),
# and their post hooks read the plain binaries of the release builds only.
PLAIN_BINARIES = (
    "programs/clickhouse",
    "programs/clickhouse-stripped",
    "programs/self-extracting/clickhouse-stripped",
)
UNUSED_BUILD_OUTPUTS = {
    BuildTypes.AMD_DEBUG: PLAIN_BINARIES,
    BuildTypes.AMD_ASAN_UBSAN: PLAIN_BINARIES,
    BuildTypes.AMD_TSAN: PLAIN_BINARIES,
    BuildTypes.AMD_MSAN: PLAIN_BINARIES,
    BuildTypes.AMD_BINARY: PLAIN_BINARIES,
    BuildTypes.ARM_BINARY: PLAIN_BINARIES,
    BuildTypes.ARM_DEBUG: PLAIN_BINARIES,
    BuildTypes.ARM_ASAN_UBSAN: PLAIN_BINARIES,
    BuildTypes.ARM_TSAN: PLAIN_BINARIES,
    BuildTypes.ARM_MSAN: PLAIN_BINARIES,
    BuildTypes.AMD_RELEASE: ("programs/stripped",),
    BuildTypes.ARM_RELEASE: ("programs/stripped",),
}


# The profiles of the release builds, in the builder image (see ci/docker/binary-builder/Dockerfile).
PGO_PROFILE = "/opt/clickhouse-profiles/clickhouse-pgo.profdata"
BOLT_PROFILE = "/opt/clickhouse-profiles/clickhouse-bolt.fdata"


def bolt_command(binary, output, profile=BOLT_PROFILE):
    """The BOLT post-link optimization of the release builds (also used by ci/jobs/reproducible_build.py)."""
    return (
        f"llvm-bolt {binary} "
        f"-o {output} "
        f"-data={profile} "
        f"-reorder-blocks=ext-tsp "
        f"-reorder-functions=cdsort "
        f"-split-functions "
        f"-split-all-cold "
        f"-split-eh "
        f"-dyno-stats "
        f"-use-gnu-stack"
    )


def checkout_submodules():
    """Populate the working trees of the submodules (also used by ci/jobs/reproducible_build.py)."""
    res = Shell.check(
        f"mkdir -p {build_dir} && git submodule sync && git submodule init",
        strict=True,
    )

    if os.path.isdir(".git/modules/contrib") and os.listdir(".git/modules/contrib"):
        # Submodule cache was restored by runner.py — just populate working trees.
        # A bare `git submodule update` walks the submodules one by one on a
        # single core (~40s of the job with nothing else running), so fan the
        # working-tree checkouts out over the idle cores, the same way
        # `contrib/update-submodules.sh` and the fast test job do it.
        print("Submodule cache detected, populating working trees from cache")
        submodules = Shell.get_output_or_raise(
            "git config --file .gitmodules --get-regexp '.*path' | sed 's/[^ ]* //'"
        ).split()
        assert submodules, "No submodule paths found in .gitmodules"
        res = res and Shell.check(
            command=f"xargs --max-procs={min(Utils.cpu_count(), 20)} --null --no-run-if-empty --max-args=1 git submodule update --depth 1 --single-branch --",
            stdin_str="\0".join(submodules) + "\0",
            retries=3,
            strict=True,
        )
    else:
        res = res and Shell.check(
            "contrib/update-submodules.sh --max-procs 10",
            retries=3,
            strict=True,
        )
    return res


class JobStages(metaclass=MetaClasses.WithIter):
    CHECKOUT_SUBMODULES = "checkout"
    CMAKE = "cmake"
    UNSHALLOW = "unshallow"
    BUILD = "build"
    PACKAGE = "package"
    UNIT = "unit"
    UPLOAD_PROFILE_DATA = "profile"


def parse_args():
    parser = argparse.ArgumentParser(description="ClickHouse Build Job")
    parser.add_argument(
        "--build-type",
        help="see BuildTypes.*",
    )
    parser.add_argument(
        "--param",
        help="Optional user-defined job start stage (for local run)",
        default=None,
    )
    parser.add_argument(
        "--build-examples",
        help="Build `clickhouse-examples` in addition to the regular targets",
        action="store_true",
    )
    parser.add_argument(
        "--shard",
        help="Build only the `i`-th of `N` shards of the object files, given as `i/N` (clang-tidy builds only)",
        default=None,
    )
    return parser.parse_args()


def parse_shard(shard):
    index, count = (int(x) for x in shard.split("/"))
    assert 1 <= index <= count, f"Invalid shard [{shard}]"
    return index, count


def get_tidy_shard_targets(index, count):
    """Return the object files of the `index`-th of `count` shards.

    Tidy builds use dummy compiler and linker launchers (see `cmake/clang_tidy.cmake`),
    so each object file is an independent clang-tidy invocation and nothing is linked.
    The object files are split by a stable hash of their path, so a file stays in the same
    shard across runs. Third-party code under `contrib/` is not checked, so it is skipped;
    whatever an object file needs (generated headers, `protoc`) is still built by ninja
    as its dependency.
    """
    output = subprocess.run(
        ["ninja", "-C", build_dir, "-t", "targets", "all"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    # A few targets are listed with absolute paths, so look at every path component.
    objects = [
        target
        for target in (line.split(":", 1)[0] for line in output.splitlines())
        if target.endswith(".o") and "contrib" not in target.split("/")
    ]
    assert objects, "No object file targets found"
    selected = [
        o
        for o in objects
        if int(hashlib.md5(o.encode()).hexdigest(), 16) % count == index - 1
    ]
    print(f"Shard {index}/{count}: {len(selected)} of {len(objects)} object files")
    return selected


def seed_large_tidy_tests(targets):
    # The toolchain's training build does not build the unit tests, so the seed has no timing
    # for them. Give the large ones an estimate, so that ninja starts them early.
    log = os.path.join(build_dir, ".ninja_log")
    if not os.path.isfile(log):
        return
    prefix = "src/CMakeFiles/unit_tests_dbms.dir/"
    known = set()
    end = 0
    with open(log) as f:
        if f.readline().strip() != "# ninja log v6":
            return
        for line in f:
            row = line.split("\t")
            if len(row) == 5:
                known.add(row[3])
                end = max(end, int(row[1]))
    with open(log, "a") as f:
        for obj in targets:
            if obj in known or not obj.startswith(prefix) or "/gtest_" not in obj:
                continue
            source = os.path.join(current_directory, "src", obj[len(prefix) : -2])
            if os.path.isfile(source) and os.path.getsize(source) >= 256 * 1024:
                f.write(f"{end}\t{end + 60000}\t0\t{obj}\t0\n")


def build_tidy_shard(index, count):
    # The targets are passed as an argument list, not through a shell, so ninja gets
    # every target name verbatim.
    targets = get_tidy_shard_targets(index, count)
    seed_large_tidy_tests(targets)
    process = subprocess.Popen(
        ["time", "-v", "ninja", "-k0", *targets],
        cwd=build_dir,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        errors="replace",
    )
    # `Result.from_commands_run` captures only what a Python callable prints, so pass
    # the output through `print` to keep the clang-tidy diagnostics in the result info.
    for line in process.stdout:
        print(line, end="", flush=True)
    return process.wait() == 0


def remove_unused_build_outputs(build_type):
    for output in UNUSED_BUILD_OUTPUTS[build_type]:
        path = f"{build_dir}/{output}"
        print(f"Remove [{path}]")
        if os.path.isdir(path):
            shutil.rmtree(path)
        else:
            os.remove(path)


def run_shell_with_output(name, command, **kwargs):
    print(f"\n>>>> {name}\n")
    kwargs["verbose"] = True
    Shell.check(command, **kwargs)
    print(f"\n<<<< {name}\n")


def warn_on_low_sccache_hit_rate(info):
    """Post a non-blocking workflow warning when the sccache hit rate is below 40% (issue #46502)."""
    exit_code, stats, stderr = Shell.get_res_stdout_stderr(
        "sccache --show-stats --stats-format json", verbose=False
    )
    if exit_code != 0 or not stats:
        info.add_workflow_warning(
            f"sccache stats unavailable ({stderr or 'no output'}) - the compiler cache may be broken or missing"
        )
        return
    # Best-effort observability: an unexpected stats blob (unparseable, or a
    # future sccache renaming these fields) must never fail an already-green build.
    try:
        counts = json.loads(stats)["stats"]
        hits = sum(counts["cache_hits"]["counts"].values())
        misses = sum(counts["cache_misses"]["counts"].values())
    except (json.JSONDecodeError, KeyError, AttributeError, TypeError) as e:
        print(f"WARNING: could not parse sccache stats, skipping hit-rate check: {e}")
        return
    total = hits + misses
    if total == 0:
        info.add_workflow_warning(
            "sccache recorded no compilations - the compiler cache may not be in use"
        )
        return
    hit_rate = 100 * hits / total
    if hit_rate < 40:
        info.add_workflow_warning(
            f"Low sccache hit rate {hit_rate:.1f}% ({hits}/{total} compilations cached) - the compiler cache may be degraded or stale"
        )


def setup_build_caches_env(info):
    """Configure compiler/clang-tidy cache environment for a build.

    Extracted so that other jobs (e.g. the unit-test bugfix validation job, which
    has to build `unit_tests_dbms` at the merge-base) configure the caches exactly
    like the regular build job and therefore hit the same shared cache entries.
    """
    # Global sccache settings for local and CI runs
    os.environ["SCCACHE_DIR"] = f"{temp_dir}/sccache"
    os.environ["SCCACHE_CACHE_SIZE"] = "40G"
    os.environ["SCCACHE_IDLE_TIMEOUT"] = "7200"
    os.environ["SCCACHE_BUCKET"] = Settings.S3_ARTIFACT_BUCKET
    os.environ["SCCACHE_S3_KEY_PREFIX"] = "ccache/sccache"
    os.environ["SCCACHE_ERROR_LOG"] = f"{build_dir}/sccache.log"
    os.environ["SCCACHE_LOG"] = "info"
    # PR builds must not pollute the shared sccache bucket. Only master/release
    # builds (pr_number == 0) and backport PRs from this repository write entries.
    backport_from_repo = (
        info.workflow_name == "BackportPR" and info.fork_name == info.repo_name
    )
    if info.pr_number > 0 and not backport_from_repo:
        os.environ["SCCACHE_S3_RW_MODE"] = "READ_ONLY"
        # Read-only builds in the main repo use the bucket anonymously; writers and other repos keep credentials.
        if info.repo_name == "ClickHouse/ClickHouse":
            os.environ["SCCACHE_S3_NO_CREDENTIALS"] = "true"
    os.makedirs(build_dir, exist_ok=True)

    if info.is_local_run:
        if os.environ.get("SCCACHE_ENDPOINT"):
            print(f"NOTE: Using custom sccache endpoint: {os.environ['SCCACHE_ENDPOINT']}")
        if os.environ.get("AWS_ACCESS_KEY_ID"):
            print("NOTE: Using custom AWS credentials for sccache")
            # Explicit credentials and anonymous access are mutually exclusive.
            os.environ.pop("SCCACHE_S3_NO_CREDENTIALS", None)
        else:
            os.environ["SCCACHE_S3_NO_CREDENTIALS"] = "true"
    else:
        # Default timeout (10min), can be too low, we run this in docker
        # anyway, will be terminated once the build is finished
        os.environ["CTCACHE_LOG_LEVEL"] = "debug"
        os.environ["CTCACHE_DIR"] = f"{temp_dir}/ccache/clang-tidy-cache"
        os.environ["CTCACHE_S3_BUCKET"] = Settings.S3_ARTIFACT_BUCKET
        os.environ["CTCACHE_S3_FOLDER"] = "ccache/clang-tidy-cache"
        # PR builds run on untrusted runners without S3 write access; only
        # master/release builds (pr_number == 0) are allowed to write entries.
        if info.pr_number > 0:
            os.environ["CTCACHE_S3_READ_ONLY"] = "true"
            # Read-only builds in the main repo read anonymously; other repos keep credentials.
            if info.repo_name == "ClickHouse/ClickHouse":
                os.environ["CTCACHE_S3_NO_CREDENTIALS"] = "true"


# Next to sccache: PR runners can only read the `ccache` prefix.
THINLTO_CACHE_S3_PATH = f"{Settings.S3_ARTIFACT_BUCKET}/ccache/thinlto_cache"
THINLTO_CACHE_DIR = f"{temp_dir}/thinlto_cache"
THINLTO_CACHE_MARKER = f"{temp_dir}/thinlto_cache.restored"
# How many commits of the build's history a restore tries before the newest archive.
THINLTO_CACHE_ANCESTORS = 10


def thinlto_cache_name(release_type, official):
    """The S3 name of a ThinLTO cache: one per build type and flavor, because entries are keyed on the compile flags.
    Official builds keep debug info, so their entries never match those of a build without it."""
    return f"{release_type}_official" if official else release_type


def uses_thinlto_cache(info, cmake_cmd, release_type, official, is_private):
    """Whether this build links with the ThinLTO cache shared through S3.

    Every ThinLTO build of master, of the merge queue into it and of the PRs into it does, with the cache of its own build
    type and flavor (`thinlto_cache_name`). Only master and merge queue builds publish. PR builds without debug info read
    the cache of the performance reference builds, which build master with the PR flags. Private PR builds are official
    builds and read the cache of the master builds.
    """
    if info.is_local_run or "-DENABLE_THINLTO=1" not in cmake_cmd:
        return False
    # The "Build profile diff" check (`CHECK_NAME` in build_profile_diff_job.py) compares with the link trace of this
    # build, which has no events for the functions taken from a cache. Private CI does not run the check.
    is_profile_diff_baseline = official and not is_private and release_type == BuildTypes.ARM_RELEASE
    if is_profile_diff_baseline:
        return False
    return info.target_branch == Settings.MAIN_BRANCH


def records_access_time(directory):
    """Whether reading a file in `directory` updates its access time (false on a `noatime` mount)."""
    probe = f"{directory}/atime-probe"
    with open(probe, "w") as f:
        f.write("probe")
    written = os.stat(probe).st_mtime_ns
    os.utime(probe, ns=(written - 60 * 10**9, written - 120 * 10**9))
    with open(probe) as f:
        f.read()
    recorded = os.stat(probe).st_atime_ns >= written
    os.remove(probe)
    return recorded


def download_thinlto_cache(info, release_type, official):
    """Downloads the archive of the cache of this build's commit or its nearest ancestor. Returns its path, or None."""
    cache_name = thinlto_cache_name(release_type, official)
    os.makedirs(THINLTO_CACHE_DIR, exist_ok=True)
    publishes = info.pr_number == 0
    # Read-only builds in the main repo read anonymously; publishers keep credentials.
    anonymous = not publishes and info.repo_name == "ClickHouse/ClickHouse"
    atime = records_access_time(THINLTO_CACHE_DIR)
    print(
        f"NOTE: the file system of the ThinLTO cache {'records' if atime else 'does not record'} access times"
    )
    if publishes and not atime:
        # The build could not tell which restored entries it used, so it publishes only its own.
        return None
    archive = f"{temp_dir}/thinlto_cache_{release_type}.tar.zst"
    # lld keys a module's entry on the modules it imports, so the archive of the
    # nearest commit of this build's history misses the fewest entries.
    history_key = "thinlto_cache_commits_sha" if info.is_merge_queue_event else "master_track_commits_sha"
    history = (info.get_kv_data(history_key) or [])[:THINLTO_CACHE_ANCESTORS]
    # A master commit's merge queue build has published the cache of the same tree.
    commits = ([info.sha] if publishes else []) + history
    for name in [f"{cache_name}/{sha}" for sha in commits] + [cache_name]:
        if S3.copy_file_from_s3(
            s3_path=f"{THINLTO_CACHE_S3_PATH}/{name}.tar.zst",
            local_path=archive,
            no_strict=True,
            anonymous=anonymous,
        ):
            print(f"ThinLTO cache: restoring [{name}]")
            return archive
    print(f"NOTE: no ThinLTO cache for [{cache_name}], the links optimize every module")
    return None


def unpack_thinlto_cache(info, archive):
    if not Shell.check(
        f"set -o pipefail; zstd -d {archive} --stdout | tar -xf - -C {THINLTO_CACHE_DIR}",
        verbose=True,
    ):
        # A partially extracted entry must not be used.
        print("WARNING: failed to extract the ThinLTO cache, the links optimize every module")
        Shell.check(f"rm -rf {THINLTO_CACHE_DIR} && mkdir -p {THINLTO_CACHE_DIR}")
    Shell.check(f"rm -f {archive}")
    print(f"ThinLTO cache: {len(os.listdir(THINLTO_CACHE_DIR))} entries restored")
    if info.pr_number == 0:
        # lld reads only the entries the links use, which updates their access time; see publish_thinlto_cache.
        Shell.check(f"touch {THINLTO_CACHE_MARKER}")
        restored = os.stat(THINLTO_CACHE_MARKER).st_mtime_ns - 60 * 10**9
        for entry in os.scandir(THINLTO_CACHE_DIR):
            if entry.is_file():
                os.utime(entry.path, ns=(restored, entry.stat().st_mtime_ns))


def publish_thinlto_cache(info, release_type, official):
    cache_name = thinlto_cache_name(release_type, official)
    if os.path.exists(THINLTO_CACHE_MARKER):
        # Keep the entries this build's links read or wrote.
        Shell.check(
            f"find {THINLTO_CACHE_DIR} -type f ! -anewer {THINLTO_CACHE_MARKER} -delete",
            verbose=True,
        )
    print(f"ThinLTO cache: {len(os.listdir(THINLTO_CACHE_DIR))} entries to publish")
    archive = f"{temp_dir}/{release_type}.tar.zst"
    if Shell.check(
        f"set -o pipefail; tar -cf - -C {THINLTO_CACHE_DIR} . | zstd -T0 -1 -q -f -o {archive}",
        verbose=True,
    ):
        for name in (f"{cache_name}/{info.sha}", cache_name):
            S3.copy_file_to_s3(
                s3_path=f"{THINLTO_CACHE_S3_PATH}/{name}.tar.zst",
                local_path=archive,
                with_rename=True,
                no_strict=True,
                tags={"retention": "default"},
            )
    Shell.check(f"rm -f {archive}")


def main():
    args = parse_args()

    stages = list(JobStages)
    stage = args.param or JobStages.CHECKOUT_SUBMODULES
    if stage:
        assert stage in JobStages, f"--param must be one of [{list(JobStages)}]"
        print(f"Job will start from stage [{stage}]")
        while stage in stages:
            stages.pop(0)
        stages.insert(0, stage)

    build_type = args.build_type.lower()
    assert (
        build_type
    ), "--build-type must be provided either as input argument or as a parameter of parametrized job in CI"
    assert (
        build_type in BUILD_TYPE_TO_CMAKE
    ), f"--build_type option is invalid [{build_type}]"
    # Only for a build without ThinLTO: with it, `clickhouse-examples` costs a second ThinLTO
    # backend run over the same modules as `clickhouse`.
    assert (
        not args.build_examples or build_type == BuildTypes.ARM_DEBUG
    ), "--build-examples is only supported for the arm_debug build"

    shard = parse_shard(args.shard) if args.shard else None
    assert not shard or build_type in (
        BuildTypes.AMD_TIDY,
        BuildTypes.ARM_TIDY,
    ), "--shard is only supported for clang-tidy builds"

    cmake_cmd = BUILD_TYPE_TO_CMAKE[build_type]
    if args.build_examples:
        cmake_cmd += " -DENABLE_EXAMPLES=1"
    info = Info()

    # A performance reference build is a master build, so it writes to the shared
    # sccache (pr_number == 0) and PR builds get cache hits from it.
    reference_build = build_type in PERFORMANCE_REFERENCE_TO_RELEASE
    assert not (
        reference_build and info.pr_number > 0
    ), "performance reference builds are only meant to run on master/release (pr_number == 0)"

    setup_build_caches_env(info)

    is_private = (
        "PRIVATE_BUILDS_TO_CMAKE" in vars() or "PRIVATE_BUILDS_TO_CMAKE" in globals()
    )
    # Private PR builds are built like the master ones: they are deployed to staging and share the ThinLTO cache of master.
    official = (info.pr_number == 0 or is_private) and not reference_build
    cmake_cmd += flavor_cmake_options(
        cmake_cmd,
        official=official,
        is_private=is_private,
    )

    # Only the jobs that publish the fuzzers keep their debug sections. Passed either
    # way: a reused build directory would keep the cached value.
    if build_type == BuildTypes.ARM_FUZZERS:
        provides = (info.job_config or {}).get("provides")
        strip = isinstance(provides, list) and ArtifactNames.ARM_FUZZERS not in provides
        cmake_cmd += f" -DSTRIP_DEBUG_SYMBOLS_AT_LINK={int(strip)}"

    # PGO/BOLT profile integration for release builds.
    pgo_profile = PGO_PROFILE
    bolt_profile = BOLT_PROFILE
    release_type = PERFORMANCE_REFERENCE_TO_RELEASE.get(build_type, build_type)
    use_pgo = release_type in (BuildTypes.AMD_RELEASE, BuildTypes.ARM_RELEASE) and os.path.isfile(pgo_profile)
    use_bolt = release_type in (BuildTypes.AMD_RELEASE, BuildTypes.ARM_RELEASE) and os.path.isfile(bolt_profile) and os.path.getsize(bolt_profile) > 0

    thinlto_cache = uses_thinlto_cache(info, cmake_cmd, release_type, official, is_private)
    thinlto_cache_download = thinlto_cache_unpack = None
    if thinlto_cache:
        # Only the links read the cache: it is downloaded during the checkout and unpacked during cmake.
        thinlto_cache_executor = ThreadPoolExecutor(max_workers=1)
        thinlto_cache_download = thinlto_cache_executor.submit(download_thinlto_cache, info, release_type, official)
        cmake_cmd += f" -DTHINLTO_CACHE_DIR={THINLTO_CACHE_DIR}"
    elif not info.is_local_run and "-DENABLE_THINLTO=1" in cmake_cmd:
        # Any other CI build links once in a fresh build directory, so it would never reuse a cache.
        cmake_cmd += " -DENABLE_THINLTO_CACHE=0"

    # PGO is best-effort: keep a PGO-free command ready so we can retry without
    # profile-guided optimization if cmake/build fails with a stale/incompatible
    # profile. BOLT has a similar fallback path applied after linking. Apply BOLT
    # before snapshotting `cmake_cmd_no_pgo` so the retry preserves `--emit-relocs`
    # and the later `llvm-bolt` step still has a relocatable binary to operate on.
    if use_bolt:
        print(f"BOLT profile found at {bolt_profile}, enabling BOLT post-link optimization")
        cmake_cmd += " -DENABLE_CLICKHOUSE_BOLT=ON"
    cmake_cmd_no_pgo = cmake_cmd
    if use_pgo:
        print(f"PGO profile found at {pgo_profile}, enabling profile-guided optimization")
        cmake_cmd += f" -DCLICKHOUSE_PGO_PROFILE_PATH={pgo_profile}"

    cmake_cmd += f" {repo_path_normalized} -B {build_dir_normalized}"
    cmake_cmd_no_pgo += f" {repo_path_normalized} -B {build_dir_normalized}"

    res = True
    results = []

    if os.getuid() == 0:
        res = res and Shell.check(
            f"git config --global --add safe.directory {current_directory}"
        )

    if res and JobStages.CHECKOUT_SUBMODULES in stages:
        results.append(
            Result.from_commands_run(name="Checkout Submodules", command=checkout_submodules)
        )
        res = results[-1].is_ok()

        # Validate `.gitmodules` (no recursive submodules, valid URLs, name == path).
        # Run it only in the arm_tidy build to avoid adding overhead to every build
        # and to the style check (which does not have submodules available).
        # A sharded tidy build runs it in the first shard only.
        if res and build_type == BuildTypes.ARM_TIDY and (not shard or shard[0] == 1):
            results.append(
                Result.from_commands_run(
                    name="Check Submodules",
                    command="./ci/jobs/scripts/check_style/check_submodules.sh",
                )
            )
            res = results[-1].is_ok()

    if thinlto_cache_download:
        # Before the steps that change the working directory: praktika records each S3 transfer in a file
        # under a relative path.
        archive = thinlto_cache_download.result()
        if archive:
            thinlto_cache_unpack = thinlto_cache_executor.submit(unpack_thinlto_cache, info, archive)
        thinlto_cache_executor.shutdown(wait=False)

    version = None
    if not info.is_local_run:
        version = CHVersion.get_current_version_from_ci_pipeline()

    if not version:
        # Repo-read fallback: the merge-queue workflow runs no version_log hook,
        # so KV storage is empty and this is the only path. The checkout is
        # shallow there, so the tweak cannot be counted from git history -- read
        # non-strict and let it degrade to the placeholder tweak instead of
        # raising, matching the pre-refactor behavior.
        version = CHVersion.get_current_version(no_strict=True)
        if not info.is_local_run:
            print(
                "WARNING: ClickHouse version has not been found in workflow kv storage - read from repo"
            )
            info.add_workflow_warning(
                "ClickHouse version has not been found in workflow kv storage"
            )
    assert version

    if res and JobStages.CMAKE in stages:
        assert version, "Failed to determine build version"
        version.write()
        if "darwin" in build_type:
            Shell.check(
                f"rm -rf {current_directory}/cmake/toolchain/darwin-x86_64 {current_directory}/cmake/toolchain/darwin-aarch64"
            )
            Shell.check(
                f"ln -sf /build/cmake/toolchain/darwin-x86_64 {current_directory}/cmake/toolchain/darwin-x86_64"
            )
            Shell.check(
                f"ln -sf /build/cmake/toolchain/darwin-x86_64 {current_directory}/cmake/toolchain/darwin-aarch64"
            )
        elif build_type in (BuildTypes.AMD_TIDY, BuildTypes.ARM_TIDY):
            run_shell_with_output("clang-tidy-cache stats", "clang-tidy-cache.py --show-stats")
        # The sccache server sometimes fails to start because of issues with S3.
        # Start it explicitly with retries before cmake, since cmake can invoke
        # the compiler during configuration. Non-fatal: build can proceed without it.
        if not Shell.check("sccache --start-server", retries=3):
            print("WARNING: sccache server failed to start, build will proceed without it")
        run_shell_with_output("sccache stats", "sccache --show-stats")
        cmake_result_index = len(results)
        results.append(
            Result.from_commands_run(
                name="Cmake configuration",
                command=cmake_cmd,
                workdir=build_dir_normalized,
            )
        )
        res = results[-1].is_ok()

        # PGO is best-effort: if cmake failed with a profile (e.g. it is stale
        # or incompatible with the current sources/toolchain), retry once
        # without `-DCLICKHOUSE_PGO_PROFILE_PATH`. If the retry succeeds the
        # fallback must not block the job, so replace the failed first attempt
        # with the successful retry — otherwise `Result.create_from` aggregates
        # the job status as FAIL because of the stranded failed child result.
        if not res and use_pgo:
            print("WARNING: cmake with PGO failed, retrying without profile-guided optimization")
            Shell.check(f"rm -f {build_dir}/CMakeCache.txt")
            retry_result = Result.from_commands_run(
                name="Cmake configuration (retry without PGO)",
                command=cmake_cmd_no_pgo,
                workdir=build_dir_normalized,
            )
            if retry_result.is_ok():
                retry_result.set_info(
                    "PGO profile was stale or incompatible; reconfigured without it (best-effort fallback)"
                )
                results[cmake_result_index] = retry_result
                use_pgo = False
                res = True
            else:
                results.append(retry_result)
                res = False

        # Pre-seed .ninja_log from toolchain for timing-based scheduling
        if res:
            ninja_log_seed = "/usr/local/share/clickhouse-build/ninja_log"
            if os.path.exists(ninja_log_seed):
                shutil.copy2(ninja_log_seed, f"{build_dir}/.ninja_log")
                print(f"Pre-seeded .ninja_log from {ninja_log_seed}")
            Shell.check("ninja --version", verbose=True)

    if thinlto_cache_unpack:
        thinlto_cache_unpack.result()

    # Activate FIPS-permissive config for OpenSSL
    os.environ["OPENSSL_CONF"] = "/etc/ssl/openssl.cnf"

    # The limited clang-tidy check has no build of its own: instead of compiling
    # the tree it generates only the sources the affected translation units are
    # built against and runs clang-tidy on those translation units. Everything
    # after this point - packaging, the unit tests, the profile upload - belongs
    # to a real build, so the job is completed here. Its verdict depends on the
    # change's set of files as well as on the checkout, and the cache digest
    # captures only the latter: two changes can produce the same merged tree with
    # different files to analyze and report, so the result is not cached.
    if build_type == BuildTypes.ARM_TIDY_CHANGED_FILES:
        if res and JobStages.BUILD in stages:
            results.append(
                clang_tidy_changed_files.run(
                    changed_files=clang_tidy_changed_files.changed_files_from_ci(info),
                    repo_dir=repo_path_normalized,
                    build_dir=build_dir_normalized,
                    temp_dir=temp_dir,
                )
            )
        Result.create_from(results=results).complete_job(do_not_cache=True)
        return

    # The checks of the fields of AST classes have no build of their own either,
    # and their verdict depends on the lines of the change, so it is not cached.
    if build_type == BuildTypes.ARM_TIDY_AST_OWNERSHIP:
        if res and JobStages.BUILD in stages:
            results.append(
                clang_tidy_ast_ownership.run(
                    changes=clang_tidy_ast_ownership.changed_lines_from_ci(
                        info, repo_path_normalized
                    ),
                    repo_dir=repo_path_normalized,
                    build_dir=build_dir_normalized,
                    temp_dir=temp_dir,
                )
            )
        Result.create_from(results=results).complete_job(do_not_cache=True)
        return

    files = []
    if res and JobStages.BUILD in stages:
        if build_type == BuildTypes.ARM_FUZZERS:
            targets = "fuzzers"
        elif build_type == BuildTypes.WASM64:
            # The multicall `clickhouse` binary builds and links for WebAssembly, and
            # `clickhouse local` executes queries under Node.js >= 24 - the smoke test
            # below pins exactly that surface. The same module also runs in browsers
            # (with the cross-origin isolation that pthreads-on-Workers require), but
            # nothing in this job verifies the browser path yet. Pinning the binary
            # target keeps the whole tree - dbms, functions, programs and the `OS_WASM`
            # platform arms - building for this target.
            targets = "clickhouse"
        elif reference_build:
            targets = "clickhouse-self-extracting"
        elif args.build_examples:
            targets = "clickhouse-bundle clickhouse-examples"
        elif build_type == BuildTypes.ARM_BINARY:
            targets = "clickhouse-bundle"
        elif build_type in (
            BuildTypes.AMD_DEBUG,
            BuildTypes.AMD_ASAN_UBSAN,
            BuildTypes.AMD_TSAN,
            BuildTypes.ARM_MSAN,
        ):
            # `clickhouse-bundle` without `clickhouse-tests`: the unit tests run on
            # the build of the other architecture.
            targets = "self-extracting"
        elif build_type in (
            BuildTypes.AMD_TIDY,
            BuildTypes.ARM_TIDY,
        ):
            targets = "-k0 all"
        elif build_type == BuildTypes.AMD_WINDOWS:
            # `clickhouse` rather than `clickhouse-bundle`: the bundle pulls in the symlinks
            # and `clickhouse-keeper`, neither of which the Windows port has. It covers
            # everything the port builds - the C++ runtime, the third-party libraries, Poco,
            # all of `src` and `programs` - so a change to any of them that does not compile
            # for Windows fails here rather than being found the next time someone
            # cross-builds by hand.
            # `clickhouse-windows-ported` is built alongside it because it is derived from the
            # contrib list rather than from what the binary happens to link, so it keeps a
            # newly added third-party library covered even when nothing depends on it yet.
            # `clickhouse-windows-selftest` carries the runtime checks that answering a query
            # does not reach; it is named here because `ENABLE_UTILS` is off in this build.
            # `self-extracting` is the published artifact: `clickhouse.exe` compressed, behind
            # the decompressor of `utils/self-extracting-executable/decompressor_windows.cpp`.
            targets = "clickhouse clickhouse-windows-ported clickhouse-windows-selftest self-extracting"
        else:
            targets = "clickhouse-bundle"

        if build_type in METRICS_AGENT_BUILDS:
            targets += " clickhouse-metrics-agent-stripped"

        if reference_build:
            # Warm sccache by compiling every object-file target ninja knows
            # about; ninja pulls in the generated headers each object depends
            # on. xargs batches the list to stay within the command-line length
            # limit. Then link only the server binary, the reference of the PR
            # performance comparison (ci/jobs/performance_tests.py).
            build_command = (
                "ninja -t targets all | cut -d: -f1 | grep -E '[.]o$' "
                "| xargs --no-run-if-empty ninja"
                f" && command time -v ninja {targets}"
            )
        elif shard:
            build_command = lambda: build_tidy_shard(*shard)
        elif build_type == BuildTypes.WASM64:
            build_command = (
                f"EM_COMPILER_WRAPPER={repo_path_normalized}/ci/jobs/scripts/emcc_sccache.sh"
                f" command time -v ninja {targets}"
            )
        else:
            build_command = f"command time -v ninja {targets}"

        build_result_index = len(results)
        results.append(
            Result.from_commands_run(
                name="Build ClickHouse",
                command=build_command,
                workdir=build_dir_normalized,
                info_extractor=Result.cpp_build_info_extractor,
            )
        )

        # PGO is best-effort: if linking with a stale/incompatible profile fails,
        # reconfigure without `-DCLICKHOUSE_PGO_PROFILE_PATH` and rebuild once.
        # As with the cmake fallback above, on a successful retry we replace
        # the failed first-attempt build result so the job is not blocked by
        # a stranded FAIL child.
        if not results[-1].is_ok() and use_pgo:
            print("WARNING: build with PGO failed, retrying without profile-guided optimization")
            Shell.check(f"rm -f {build_dir}/CMakeCache.txt")
            retry_cmake = Result.from_commands_run(
                name="Cmake configuration (retry without PGO)",
                command=cmake_cmd_no_pgo,
                workdir=build_dir_normalized,
            )
            if retry_cmake.is_ok():
                retry_build = Result.from_commands_run(
                    name="Build ClickHouse (retry without PGO)",
                    command=build_command,
                    workdir=build_dir_normalized,
                    info_extractor=Result.cpp_build_info_extractor,
                )
                if retry_build.is_ok():
                    retry_build.set_info(
                        "PGO profile was stale or incompatible; rebuilt without it (best-effort fallback)"
                    )
                    results[build_result_index] = retry_build
                    use_pgo = False
                else:
                    results.append(retry_cmake)
                    results.append(retry_build)
            else:
                results.append(retry_cmake)

        run_shell_with_output("sccache stats", "sccache --show-stats")
        # wasm64 configures CMake without a compiler cache, but its compilations go through sccache (EM_COMPILER_WRAPPER above)
        if not reference_build and (
            build_type == BuildTypes.WASM64 or "-DCOMPILER_CACHE=disabled" not in cmake_cmd
        ):
            warn_on_low_sccache_hit_rate(info)
        if build_type in (BuildTypes.AMD_TIDY, BuildTypes.ARM_TIDY):
            run_shell_with_output("clang-tidy-cache stats", "clang-tidy-cache.py --show-stats")
            clang_tidy_cache_log = "./ci/tmp/clang-tidy-cache.log"
            Shell.check(f"cp /tmp/clang-tidy-cache.log {clang_tidy_cache_log}")
            files.append(clang_tidy_cache_log)
            run_shell_with_output(
                "clang-tidy-cache.log stats",
                f'echo "$(grep "exists in cache" {clang_tidy_cache_log} | wc -l) in cache\n'
                f'$(grep "does not exist in cache" {clang_tidy_cache_log} | wc -l) not in cache"',
            )
            # Per-file clang-tidy durations (start and end of every ninja edge). The entries
            # of this build follow the ones pre-seeded from the toolchain and the estimates for
            # the large unit tests.
            ninja_log = "./ci/tmp/ninja_log.txt"
            Shell.check(f"cp {build_dir}/.ninja_log {ninja_log}")
            files.append(ninja_log)
        run_shell_with_output("Output programs", f"ls -l {build_dir}/programs/")
        Shell.check("pwd")
        res = results[-1].is_ok()
        if res and thinlto_cache and info.pr_number == 0:
            publish_thinlto_cache(info, release_type, official)

        if build_type == BuildTypes.AMD_WINDOWS and res:
            # Run what was just linked. Until this existed the Windows port was only ever
            # compiled, so every runtime assumption in it - the terminal and console-encoding
            # queries, the socket and file-mapping wrappers, `setThreadName`, the loopback
            # `WakeupFd` - was untested, and the build doc had to say so. `clickhouse-local`
            # answering a trivial query exercises the whole startup path: configuration,
            # the temporary data directory, the thread pools and one query pipeline.
            #
            # Wine, not an emulator: this job runs on an `amd64` runner (see
            # `ci/defs/job_configs.py`) precisely so the `x86_64` PE executes natively.
            # `WINEPREFIX` under the job's own tmp directory keeps the prefix out of `$HOME`,
            # and `wineboot --init` creates it up front so the query does not race the
            # first-run bootstrap. `WINEDEBUG=-all` silences Wine's own diagnostics; a real
            # failure still comes out of ClickHouse on stderr.
            # `wine`, not `wine64`: the `wine64` package is only the loader and the DLLs and
            # installs nothing into `PATH`; `wine` is the launcher, and it selects the 64-bit
            # loader when it is installed.
            # The commands below interpolate these directories into shell commands - into `rm -rf`
            # among others, and into single-quoted configuration text - so a path that the shell
            # would split or reinterpret could make them act on another directory. Refuse to run
            # rather than quote each use differently.
            if shlex.quote(Utils.cwd()) != Utils.cwd():
                raise RuntimeError(
                    f"The Windows checks under Wine need a checkout path without characters special to the shell, got {Utils.cwd()!r}"
                )
            wine_prefix = f"{Utils.cwd()}/ci/tmp/wineprefix"
            wine_env = "WINEDEBUG=-all WINEPREFIX=" + wine_prefix
            formats_dir = f"{Utils.cwd()}/ci/tmp/windows-formats"
            # The rows that the checks of the file formats write and read back, their structure, and a checksum of them.
            # The files are read with the structure given, because a format may return a wider type than was written:
            # `Date32` for `Date`, for example.
            format_rows = (
                "SELECT number AS n, toString(number) AS s, [number, number + 1] AS a,"
                " toDate('2020-01-01') + number % 1000 AS d, if(number % 3 = 0, NULL, number % 7) AS x FROM numbers(100000)"
            )
            format_structure = "n UInt64, s String, a Array(UInt64), d Date, x Nullable(UInt64)"
            format_checksum = "count(), sum(cityHash64(n, s, a, d, ifNull(x, 100)))"
            # `alltypes_plain` of the test data: the same eight rows in Parquet and in Avro, written by other implementations.
            alltypes_structure = (
                "id Int32, bool_col Bool, tinyint_col Int32, smallint_col Int32, int_col Int32,"
                " bigint_col Int64, date_string_col String, string_col String"
            )
            backup_dir = f"{Utils.cwd()}/ci/tmp/windows-backup-non-ascii"
            template_dir = f"{Utils.cwd()}/ci/tmp/windows-template"
            disks_dir = f"{Utils.cwd()}/ci/tmp/windows-disks"
            fsync_dir = f"{Utils.cwd()}/ci/tmp/windows-fsync"
            freeze_dir = f"{Utils.cwd()}/ci/tmp/windows-freeze"
            unicode_dir = f"{Utils.cwd()}/ci/tmp/windows-unicode-files"
            plain_rewritable_dir = f"{Utils.cwd()}/ci/tmp/windows-plain-rewritable"
            cache_dir = f"{Utils.cwd()}/ci/tmp/windows-cache"
            self_extracting_dir = f"{Utils.cwd()}/ci/tmp/windows-self-extracting"
            server_dir = f"{Utils.cwd()}/ci/tmp/windows-server"
            # A check of the output takes it with `out="$(...)" && test "$out" = ...` rather than
            # `test "$(...)" = ...`: the status of a command substitution inside an argument is
            # discarded, so a process that prints the expected result and then fails would pass.
            wine_commands = [
                ("Initialize the Wine prefix", f"{wine_env} wine wineboot --init"),
                ("clickhouse.exe --version", f"{wine_env} wine {build_dir}/programs/clickhouse.exe --version"),
                (
                    "clickhouse.exe local --query \"SELECT 1\"",
                    f'{wine_env} wine {build_dir}/programs/clickhouse.exe local --query "SELECT 1"',
                ),
                # The published artifact is the self-extracting executable. The check runs a
                # copy of it, because the first run replaces the file with the program: the
                # copy must become identical to `programs/clickhouse.exe`, and the query must
                # be answered by that very run. What remains of the self-extracting executable,
                # `clickhouse.exe.compressed`, cannot be deleted during that run, so the program
                # deletes it when it starts the next time: nothing else must be left after the
                # second run. See `utils/self-extracting-executable/decompressor_windows.cpp`.
                (
                    "Self-extracting clickhouse.exe",
                    f"rm -rf {self_extracting_dir} && mkdir -p {self_extracting_dir}"
                    f" && cp {build_dir}/programs/self-extracting/clickhouse.exe {self_extracting_dir}/clickhouse.exe"
                    f" && out=\"$({wine_env} wine {self_extracting_dir}/clickhouse.exe local --query \"SELECT 1\")\""
                    f" && test \"$out\" = 1"
                    f" && cmp {self_extracting_dir}/clickhouse.exe {build_dir}/programs/clickhouse.exe"
                    f" && out=\"$({wine_env} wine {self_extracting_dir}/clickhouse.exe local --query \"SELECT 2\")\""
                    f" && test \"$out\" = 2"
                    f" && ls -l {self_extracting_dir} && test \"$(ls {self_extracting_dir})\" = clickhouse.exe",
                ),
                # Answering a query leaves the rest of the port untested: the emulation
                # of socket flags Winsock does not have, and the memory limit a job
                # object imposes, are on no path a `SELECT` takes. See
                # `utils/windows-selftest`.
                (
                    "clickhouse-windows-selftest.exe",
                    f"{wine_env} wine {build_dir}/utils/windows-selftest/clickhouse-windows-selftest.exe",
                ),
                # Backups to a destination named outside ASCII, checked by the name of
                # the directory on the host - the one thing a code-page conversion on the
                # way into `std::filesystem` changes without failing the round trip.
                (
                    "Backup to a non-ASCII destination",
                    f"{wine_env} ./utils/windows-selftest/backup-non-ascii-names.sh"
                    f" {backup_dir} \"$({wine_env} winepath -w {backup_dir})\""
                    f" wine {build_dir}/programs/clickhouse.exe",
                ),
                # A non-ASCII argument reaches the query as UTF-8: the C runtime decodes
                # `argv` through the active code page, and `main` rebuilds it from the wide
                # command line. `LC_ALL=C.UTF-8` makes Wine decode the Unix command line as
                # UTF-8 in the first place. `тест` is `D182D0B5D181D182` in UTF-8.
                (
                    "Non-ASCII command-line argument",
                    f"out=\"$(LC_ALL=C.UTF-8 {wine_env} wine {build_dir}/programs/clickhouse.exe"
                    f" local --query \"SELECT hex('тест')\")\" && test \"$out\" = D182D0B5D181D182",
                ),
                # A script named outside ASCII, passed as the positional argument: both probes
                # for an existing file must take the name as UTF-8, not through the code page.
                (
                    "Non-ASCII script as the positional argument",
                    f"rm -rf {unicode_dir} && mkdir -p {unicode_dir}"
                    f" && printf 'SELECT 42' > {unicode_dir}/тест.sql"
                    f" && out=\"$(LC_ALL=C.UTF-8 {wine_env} wine {build_dir}/programs/clickhouse.exe"
                    f" local Z:{unicode_dir}/тест.sql)\" && test \"$out\" = 42",
                ),
                # An existing error log named outside ASCII is kept, and the errors go to a file
                # with `_new` appended: the probe for the existing file and the file that is
                # opened must agree on the name.
                (
                    "Existing non-ASCII error log is not overwritten",
                    f"mkdir -p {unicode_dir} && printf 'keep this log' > {unicode_dir}/café.csv"
                    f" && LC_ALL=C.UTF-8 {wine_env} wine {build_dir}/programs/clickhouse.exe local"
                    f" --query \"SELECT * FROM format(CSV, 'x UInt32', 'bad\\n1\\n')"
                    f" SETTINGS input_format_allow_errors_num = 1, input_format_allow_errors_ratio = 1,"
                    f" input_format_parallel_parsing = 0,"
                    f" input_format_record_errors_file_path = 'Z:{unicode_dir}/café.csv' FORMAT Null\""
                    f" && test \"$(cat {unicode_dir}/café.csv)\" = 'keep this log'"
                    f" && test -s {unicode_dir}/café.csv_new",
                ),
                # A top-level directory named outside ASCII on a `plain_rewritable` disk: created
                # by one process and listed by another, which reloads it from the metadata. The
                # probe for reserved names must not convert the name through the code page.
                # `disks --query` exits with zero even when the command fails, so only the
                # listing tells what happened; it is printed for the report. `clickhouse-disks`
                # writes through `std::cout`, which ends lines with CRLF on Windows; the CR is removed
                # after the assignment rather than with a pipe, which would lose the exit status of `wine`.
                (
                    "plain_rewritable directory named outside ASCII",
                    f"rm -rf {plain_rewritable_dir} && mkdir -p {plain_rewritable_dir}/objects"
                    f" && printf '<clickhouse><path>{plain_rewritable_dir}/data/</path><storage_configuration><disks><p>"
                    f"<type>object_storage</type><object_storage_type>local</object_storage_type>"
                    f"<metadata_type>plain_rewritable</metadata_type><path>{plain_rewritable_dir}/objects/</path>"
                    f"</p></disks></storage_configuration></clickhouse>' > {plain_rewritable_dir}/config.xml"
                    f" && LC_ALL=C.UTF-8 {wine_env} wine {build_dir}/programs/clickhouse.exe disks"
                    f" --config-file {plain_rewritable_dir}/config.xml --disk p --query \"mkdir резерв\" 2>&1"
                    f" && listing=\"$(LC_ALL=C.UTF-8 {wine_env} wine {build_dir}/programs/clickhouse.exe disks"
                    f" --config-file {plain_rewritable_dir}/config.xml --disk p --query \"list .\")\""
                    f" && listing=${{listing//$'\\r'/}}"
                    f" && echo \"listing: [$listing]\" && find {plain_rewritable_dir}/objects"
                    f" && test \"$listing\" = резерв",
                ),
                # A filesystem cache under a directory named outside ASCII, started over an empty
                # key directory left from a previous run: loading queues it for removal, and the
                # path must stay UTF-8 on the way there.
                (
                    "Filesystem cache with an empty key directory under a non-ASCII root",
                    f"rm -rf {cache_dir} && mkdir -p {cache_dir}/data/cache/кэш/abc/abc00000000000000000000000000000"
                    f" && printf '<clickhouse><storage_configuration><disks><blob><type>local_blob_storage</type>"
                    f"<path>{cache_dir}/blob/</path></blob><blob_cache><type>cache</type><disk>blob</disk>"
                    f"<path>кэш/</path><max_size>100Mi</max_size></blob_cache></disks></storage_configuration>"
                    f"</clickhouse>' > {cache_dir}/config.xml"
                    f" && out=\"$(LC_ALL=C.UTF-8 {wine_env} wine {build_dir}/programs/clickhouse.exe local"
                    f" --config-file {cache_dir}/config.xml --path Z:{cache_dir}/data"
                    f" --query \"SELECT count() FROM system.filesystem_cache\")\" && test \"$out\" = 0",
                ),
                # The numeric stack traces of `system.errors` must not publish runtime
                # addresses, which defeat ASLR: a frame in the executable is stored as its
                # offset in the image, any other frame as zero. The image is loaded at or
                # above `0x140000000`, so every runtime address is above `0x100000000`, and
                # an offset is below it.
                (
                    "No runtime addresses in system.errors",
                    f"out=\"$({wine_env} wine {build_dir}/programs/clickhouse.exe local --ignore-error"
                    f" --query \"SELECT throwIf(1); SELECT length(last_error_trace) > 0"
                    f" AND arrayAll(x -> x < 0x100000000, last_error_trace) FROM system.errors"
                    f" WHERE name = 'FUNCTION_THROW_IF_VALUE_IS_NON_ZERO'\" 2>/dev/null)\" && test \"$out\" = 1",
                ),
                # A drive-qualified template path: the colon of `Z:` must not be taken for
                # the separator of a message name. Wine maps `Z:` to the host's `/`.
                (
                    "Template file named by a drive-qualified path",
                    f"mkdir -p {template_dir} && printf 'Row: ${{x:Quoted}}' > {template_dir}/row.tpl"
                    f" && out=\"$({wine_env} wine {build_dir}/programs/clickhouse.exe local"
                    f" --format_template_row=Z:{template_dir}/row.tpl --query \"SELECT 1 AS x FORMAT Template\")\""
                    f" && test \"$out\" = 'Row: 1'",
                ),
                # The built-in `local` disk is rooted at the root of the current drive (`Z:`
                # here), so a path on another drive must be refused rather than stripped to
                # the same relative path on `Z:`. Wine maps `C:` to `drive_c` of the prefix.
                # The first `remove` checks that a path on the current drive still works.
                # `disks --query` exits with zero even when the command fails, so only the
                # files tell what happened.
                (
                    "clickhouse.exe disks keeps the drive of a path",
                    f"rm -rf {disks_dir} {wine_prefix}/drive_c{disks_dir}"
                    f" && mkdir -p {disks_dir} {wine_prefix}/drive_c{disks_dir}"
                    f" && printf '<clickhouse><path>{disks_dir}/data/</path></clickhouse>' > {disks_dir}/config.xml"
                    f" && touch {disks_dir}/control.txt {disks_dir}/victim.txt {wine_prefix}/drive_c{disks_dir}/victim.txt"
                    f" && {wine_env} wine {build_dir}/programs/clickhouse.exe disks --config-file {disks_dir}/config.xml"
                    f" --disk local --query \"remove Z:{disks_dir}/control.txt\""
                    f" && test ! -e {disks_dir}/control.txt"
                    f" && {{ {wine_env} wine {build_dir}/programs/clickhouse.exe disks --config-file {disks_dir}/config.xml"
                    f" --disk local --query \"remove C:{disks_dir}/victim.txt\"; true; }}"
                    f" && test -f {disks_dir}/victim.txt && test -f {wine_prefix}/drive_c{disks_dir}/victim.txt",
                ),
                # A persistent `MergeTree` table with `fsync_after_insert`: when the insert
                # finishes, the files of the part are flushed through descriptors opened for
                # that alone, which need write access for `FlushFileBuffers`. Two inserts, so
                # that the second one syncs files other than those of the first.
                (
                    "INSERT with fsync_after_insert",
                    f"rm -rf {fsync_dir} && mkdir -p {fsync_dir}"
                    f" && out=\"$({wine_env} wine {build_dir}/programs/clickhouse.exe local --path Z:{fsync_dir}"
                    f" --query \"CREATE TABLE t (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS fsync_after_insert = 1;"
                    f" INSERT INTO t SELECT number FROM numbers(1000);"
                    f" INSERT INTO t SELECT number FROM numbers(1000);"
                    f" SELECT count() FROM t\")\" && test \"$out\" = 2000",
                ),
                # The file formats that come from third-party code: the definitions of Parquet and Arrow
                # (Thrift and FlatBuffers), the library of Avro, and the Rust crates of Vortex, which are
                # the only Rust code in this build. ORC needs none, and is here because nothing else reads
                # or writes it. Every format writes the rows to a file and reads them back; the comparison
                # of the checksums prints 1.
                (
                    "Parquet, ORC, Arrow, ArrowStream, Avro and Vortex: write and read back",
                    f"rm -rf {formats_dir} && mkdir -p {formats_dir}"
                    f" && for format in Parquet ORC Arrow ArrowStream Avro Vortex; do"
                    f" out=\"$({wine_env} wine {build_dir}/programs/clickhouse.exe local --query \""
                    f"INSERT INTO FUNCTION file('Z:{formats_dir}/data.$format', $format) {format_rows};"
                    f" SELECT (SELECT {format_checksum} FROM file('Z:{formats_dir}/data.$format', $format, '{format_structure}'))"
                    f" = (SELECT {format_checksum} FROM ({format_rows}))\")\""
                    f" && echo \"$format: $out\" && test \"$out\" = 1 || exit 1; done",
                ),
                # The same with every compression method of Parquet and every codec of Avro: Snappy, Brotli,
                # bzip2 and the others are separate libraries, and `ENABLE_LIBRARIES` is off in this build.
                (
                    "Parquet and Avro: every compression method",
                    f"mkdir -p {formats_dir}"
                    f" && for case in"
                    f" Parquet:output_format_parquet_compression_method:none"
                    f" Parquet:output_format_parquet_compression_method:snappy"
                    f" Parquet:output_format_parquet_compression_method:lz4"
                    f" Parquet:output_format_parquet_compression_method:brotli"
                    f" Parquet:output_format_parquet_compression_method:zstd"
                    f" Parquet:output_format_parquet_compression_method:gzip"
                    f" Avro:output_format_avro_codec:null"
                    f" Avro:output_format_avro_codec:deflate"
                    f" Avro:output_format_avro_codec:snappy"
                    f" Avro:output_format_avro_codec:zstd"
                    f" Avro:output_format_avro_codec:bzip2"
                    f" Avro:output_format_avro_codec:xz;"
                    f" do IFS=: read -r format setting method <<< \"$case\";"
                    f" out=\"$({wine_env} wine {build_dir}/programs/clickhouse.exe local --query \""
                    f"INSERT INTO FUNCTION file('Z:{formats_dir}/$method.$format', $format) {format_rows}"
                    f" SETTINGS $setting = '$method';"
                    f" SELECT (SELECT {format_checksum} FROM file('Z:{formats_dir}/$method.$format', $format, '{format_structure}'))"
                    f" = (SELECT {format_checksum} FROM ({format_rows}))\")\""
                    f" && echo \"$format, $method: $out\" && test \"$out\" = 1 || exit 1; done",
                ),
                # Files that other implementations wrote, from the data of the functional tests.
                (
                    "Parquet and Avro: files written by other implementations",
                    f"for file in data_parquet/alltypes_plain.parquet data_avro/alltypes_plain.avro"
                    f" data_avro/alltypes_plain.bzip2.avro data_avro/alltypes_plain.xz.avro; do"
                    f" out=\"$({wine_env} wine {build_dir}/programs/clickhouse.exe local --query \""
                    f"SELECT (count(), sum(cityHash64(*))) = (8, 13076586113287089442)"
                    f" FROM file('Z:{Utils.cwd()}/tests/queries/0_stateless/$file', auto, '{alltypes_structure}')\")\""
                    f" && echo \"$file: $out\" && test \"$out\" = 1 || exit 1; done",
                ),
                # `FREEZE` makes the source files read-only before hard-linking them. On
                # Windows that attribute forbids deletion and is shared by the hard links, so
                # it would leave both the snapshot and the part undeletable. Nothing but
                # `shadow/increment.txt` may remain after `UNFREEZE` and `DROP TABLE ... SYNC`.
                (
                    "FREEZE, UNFREEZE and DROP remove all part files",
                    f"rm -rf {freeze_dir} && mkdir -p {freeze_dir}"
                    f" && {wine_env} wine {build_dir}/programs/clickhouse.exe local --path Z:{freeze_dir}"
                    f" --query \"CREATE TABLE t (x UInt64) ENGINE = MergeTree ORDER BY x;"
                    f" INSERT INTO t VALUES (1);"
                    f" ALTER TABLE t FREEZE WITH NAME 's' FORMAT Null;"
                    f" ALTER TABLE t UNFREEZE WITH NAME 's' FORMAT Null;"
                    f" DROP TABLE t SYNC\""
                    f" && test -z \"$(find {freeze_dir}/store {freeze_dir}/shadow -type f ! -name increment.txt)\"",
                ),
                # The server, which is the only program of the binary that listens: its startup,
                # the accept loops of its protocols and its shutdown are on no path that
                # `clickhouse-local` takes. The script starts it without a configuration file,
                # queries it over HTTP from the host and over the native protocol with
                # `clickhouse.exe client`, stops it with `SYSTEM SHUTDOWN`, which must make it exit
                # with 0, and starts it again on the data that it has left, with a configuration
                # file, a log file and a pid file given by their Windows paths.
                (
                    "clickhouse.exe server",
                    f"{wine_env} ./utils/windows-selftest/server.sh"
                    f" {server_dir} \"$({wine_env} winepath -w {server_dir})\""
                    f" wine {build_dir}/programs/clickhouse.exe",
                ),
            ]
            # Run all of them even after one fails: while the port is being brought up every
            # round of this job is the only way to learn anything about how the binary behaves,
            # so one failure should not hide what the commands after it would have said. Each
            # command gets a result of its own, because `Result.from_commands_run` with
            # `fail_fast=False` reports the status of the last command only.
            wine_results = [
                Result.from_commands_run(
                    name=f"Run under Wine: {name}",
                    command=command,
                    with_info=True,
                )
                for name, command in wine_commands
            ]
            results.extend(wine_results)
            res = all(result.is_ok() for result in wine_results)

        # Apply BOLT post-link optimization if profiles are available
        if res and use_bolt:
            clickhouse_binary = f"{build_dir}/programs/clickhouse"
            clickhouse_bolted = f"{build_dir}/programs/clickhouse.bolt"
            bolt_cmd = bolt_command(clickhouse_binary, clickhouse_bolted, bolt_profile)
            bolt_result = Result.from_commands_run(
                name="BOLT optimization",
                command=bolt_cmd,
            )
            results.append(bolt_result)
            if bolt_result.is_ok():
                # Replace original binary with BOLT-optimized version
                Shell.check(f"mv {clickhouse_bolted} {clickhouse_binary}")
                # Rebuild the self-extracting bundle so uploaded artifacts contain the BOLT-optimized binary
                results.append(
                    Result.from_commands_run(
                        name="Rebuild self-extracting bundle after BOLT",
                        command=f"ninja clickhouse-self-extracting",
                        workdir=build_dir_normalized,
                    )
                )
                if results[-1].is_ok():
                    print("BOLT optimization applied successfully, self-extracting bundle rebuilt")
                else:
                    print("WARNING: Failed to rebuild self-extracting bundle after BOLT")
                    res = False
            else:
                # BOLT is best-effort: if it fails, continue with the unoptimized binary
                print("WARNING: BOLT optimization failed, continuing with unoptimized binary")
                results[-1] = Result(
                    name="BOLT optimization (skipped)",
                    status=Result.Status.OK,
                    info="BOLT post-processing failed (best-effort), using PGO-only binary",
                )

        if res and build_type == BuildTypes.AMD_MSAN:
            results.append(relocation_headroom.check(build_dir, info))

        # The point of `Build (wasm64)` is a `clickhouse local` that runs, not one that
        # merely links: execute queries under Node.js, covering the advertised surface -
        # a `MergeTree` table is created, filled and aggregated, which exercises the
        # in-memory filesystem and the `CREATE`/`INSERT`/`SELECT` path, not just constant
        # expression evaluation. The module runs from a directory holding only the two
        # files the CH_WASM64 artifact uploads, which also proves the artifact is complete
        # (since Emscripten 3.1.58 the pthread worker code is embedded in the main JS
        # file, so there is no `.worker.js` sidecar). Known upstream wart: after `exit(0)`
        # one Web Worker survives the runtime teardown and keeps the Node.js process
        # alive, so Node.js runs in the background and is killed as soon as the expected
        # output appears, instead of paying a fixed `timeout` on every green run. The
        # 300-second polling loop is only the worst-case deadline for module startup.
        # Accepted exit statuses: 0 (clean self-exit; the output is still checked by the
        # final grep), or 137 (128+SIGKILL) - and 137 only when this script is the one that
        # delivered the `SIGKILL`, i.e. the expected output was seen and the `kill` succeeded.
        # A `SIGKILL` from anyone else - the out-of-memory killer, the job timeout, the CI
        # infrastructure - is not our kill and fails the job, as does anything else: a trap,
        # an uncaught exception, an engine crash, even one after the output was produced.
        if res and build_type == BuildTypes.WASM64:
            smoke_dir = f"{temp_dir}/wasm_smoke"
            smoke_query = (
                "CREATE TABLE t (id UInt64, s String) ENGINE = MergeTree ORDER BY id; "
                "INSERT INTO t SELECT number, toString(number) FROM numbers(1000); "
                "SELECT concat(toString(count()), '-', toString(sum(id)), '-', max(s)) FROM t"
            )
            results.append(
                Result.from_commands_run(
                    name="Run clickhouse local under Node.js",
                    command=[
                        f"rm -rf {smoke_dir} && mkdir -p {smoke_dir}",
                        f"cp {build_dir}/programs/clickhouse.js {build_dir}/programs/clickhouse.wasm {smoke_dir}/",
                        "node --version",
                        f'cd {smoke_dir} || exit 1; node clickhouse.js local --tmp --multiquery "{smoke_query}" > smoke.out 2> smoke.err & pid=$!; '
                        "found=0; for i in $(seq 1 300); do "
                        "grep -qx 1000-499500-999 smoke.out 2>/dev/null && { found=1; break; }; "
                        'kill -0 "$pid" 2>/dev/null || break; sleep 1; done; '
                        'if kill -9 "$pid" 2>/dev/null && [ "$found" -eq 1 ]; then killed=1; else killed=0; fi; '
                        'wait "$pid"; status=$?; '
                        'echo "output found: $found, killed by us: $killed, exit status: $status"; cat smoke.err; '
                        '[ "$status" -eq 0 ] || { [ "$killed" -eq 1 ] && [ "$status" -eq 137 ]; }',
                        f"grep -x 1000-499500-999 {smoke_dir}/smoke.out",
                    ],
                )
            )
            res = results[-1].is_ok()

        # Cross-compiled builds that nothing else in CI executes: start the server under QEMU,
        # so a bug that only shows at run time is caught, e.g. #127366 on ppc64le.
        if res and build_type in qemu_smoke.TARGETS:
            results.append(qemu_smoke.check(build_dir, current_directory, temp_dir, build_type))
            res = results[-1].is_ok()

    if (
        res
        and JobStages.PACKAGE in stages
        and build_type in BUILD_TYPE_TO_DEB_PACKAGE_TYPE
        and not info.is_local_run
        and provides_packages(info.job_config)
    ):
        if "amd" in build_type:
            deb_arch = "amd64"
        else:
            deb_arch = "arm64"

        assert Shell.check(f"rm -f {temp_dir}/*.deb {temp_dir}/*.rpm {temp_dir}/*.tgz {temp_dir}/*.tgz.sha512")

        results.append(
            Result.from_commands_run(
                name="Build Packages",
                command=[
                    f"ln -sfn {build_dir_normalized} {Utils.cwd()}/packages/build-dir",
                    f"cd {Utils.cwd()}/packages/ && OUTPUT_DIR={temp_dir} BUILD_TYPE={BUILD_TYPE_TO_DEB_PACKAGE_TYPE[build_type]} VERSION_STRING={version.string} DEB_ARCH={deb_arch} ./build --deb --rpm --tgz",
                ],
                workdir=build_dir_normalized,
                with_log=True,
            )
        )
        res = results[-1].is_ok()

    # These build types publish their self-extracting binaries to
    # builds.clickhouse.com (see build_master_head_hook.py): universal.sh routes
    # modern hosts to the release artifacts and older CPUs to amd64compat /
    # aarch64v80compat.
    published_static_builds = (
        BuildTypes.AMD_RELEASE,
        BuildTypes.ARM_RELEASE,
        BuildTypes.AMD_COMPAT,
        BuildTypes.ARM_V80COMPAT,
    )

    if res and build_type in published_static_builds:
        # Published binaries must be fully static: no dynamic loader (PT_INTERP)
        # and no shared library dependencies (DT_NEEDED). The self-extracting
        # wrapper starts with the decompressor ELF, so the same assertions
        # cover the decompressor as well.
        results.append(
            Result.from_commands_run(
                name="not dynamically linked",
                command=[
                    f'test "$(readelf -l {build_dir_normalized}/programs/clickhouse | grep -c INTERP)" = 0',
                    f"test \"$(readelf -d {build_dir_normalized}/programs/clickhouse 2>/dev/null | grep -c '(NEEDED)')\" = 0",
                    f'test "$(readelf -l {build_dir_normalized}/programs/self-extracting/clickhouse-stripped | grep -c INTERP)" = 0',
                    f"test \"$(readelf -d {build_dir_normalized}/programs/self-extracting/clickhouse-stripped 2>/dev/null | grep -c '(NEEDED)')\" = 0",
                ],
            )
        )
        res = results[-1].is_ok()

    if res and build_type in published_static_builds:
        # Smoke-test the exact artifact universal.sh downloads: the
        # self-extracting clickhouse-stripped (uploaded as the public
        # "clickhouse"). Run a copy - the wrapper replaces itself with the
        # decompressed binary on first run, and the original file must stay
        # intact for the artifact upload.
        #
        # Execute only when the host matches the target architecture: amd
        # builds cross-compile on aarch64 runners, where the wrapper would run
        # under binfmt qemu emulation - baseline x86-64 (amd_compat) survives
        # it, but the x86-64-v3 code in amd_release hits unsupported
        # instructions (SIGILL). amd_compat is the exception: it runs under
        # the emulation, and no later job consumes its artifact, so skipping
        # here would leave the published amd64compat wrapper entirely
        # unexecuted in CI. amd_release needs no such exception - its binary
        # is exercised by every amd test lane.
        target_is_arm = "amd" not in build_type
        if target_is_arm == Utils.is_arm() or build_type == BuildTypes.AMD_COMPAT:
            # The commands run through a shell, and the directory comes from the checkout path.
            smoke_dir = shlex.quote(f"{temp_dir}/self_extracting_smoke")
            smoke_binary = shlex.quote(f"{temp_dir}/self_extracting_smoke/clickhouse")
            stripped_binary = shlex.quote(
                f"{build_dir_normalized}/programs/self-extracting/clickhouse-stripped"
            )
            results.append(
                Result.from_commands_run(
                    name="self-extracting binary smoke test",
                    command=[
                        f"rm -rf -- {smoke_dir} && mkdir -p -- {smoke_dir}",
                        f"cp -- {stripped_binary} {smoke_binary}",
                        f"{smoke_binary} --version",
                        f'{smoke_binary} local --query "SELECT 1"',
                        f"rm -rf -- {smoke_dir}",
                    ],
                )
            )
            res = results[-1].is_ok()
        else:
            results.append(
                Result(
                    name="self-extracting binary smoke test",
                    status=Result.Status.SKIPPED,
                    info="host architecture does not match the target - cannot execute the wrapper",
                )
            )

        if res and build_type in METRICS_AGENT_BUILDS and target_is_arm == Utils.is_arm():
            agent = shlex.quote(f"{build_dir_normalized}/programs/clickhouse-metrics-agent-stripped")
            results.append(
                Result.from_commands_run(
                    name="clickhouse-metrics-agent smoke test",
                    command=f"{agent} --once > /dev/null",
                )
            )
            res = results[-1].is_ok()

    if res and not info.is_local_run and build_type in UNUSED_BUILD_OUTPUTS:
        results.append(
            Result.from_commands_run(
                name="Remove unused build outputs",
                command=lambda: remove_unused_build_outputs(build_type),
            )
        )
        res = results[-1].is_ok()

    # A failed relocation headroom check fails the job without dropping the jobs that use its artifacts.
    headroom_only = any(r.name == relocation_headroom.NAME and not r.is_ok() for r in results) and all(
        r.is_ok() for r in results if r.name != relocation_headroom.NAME
    )
    Result.create_from(results=results, files=files).complete_job(
        do_not_block_pipeline_on_failure=headroom_only, do_not_cache=any(r.do_not_cache() for r in results)
    )


if __name__ == "__main__":
    main()
