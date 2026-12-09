# Builds `cmake/compiler_launcher.c` at configure time: one program that does what the compiler launchers
# `cmake/relative_source_path.sh` and `cmake/heavy_build_check_scripts/prlimit_*.sh` do, and applies a chain of them in one
# process. The two scripts cost two shells, ~14 ms of CPU, for each of the ~15k compiles of a build, and as much latency
# for a compile that is a cache hit.
#
# Sets COMPILER_LAUNCHER_DIR to the directory with the links `relative_source_path`, `prlimit_generic` and
# `prlimit_sanitizers` to the program, used instead of the scripts of these names. It is built for the host, against the
# glibc sysroot of the host architecture in `contrib/sysroot`, so it needs a Linux host of an architecture with a sysroot
# and a compiler that can target it, which `emcc` of the WebAssembly build is not. Elsewhere the scripts are used.

set (COMPILER_LAUNCHER_DIR "")

set (COMPILER_LAUNCHER_SYSROOT "${PROJECT_SOURCE_DIR}/contrib/sysroot/linux-${CMAKE_HOST_SYSTEM_PROCESSOR}")
if (CMAKE_HOST_SYSTEM_NAME STREQUAL "Linux" AND NOT OS_WASM AND EXISTS "${COMPILER_LAUNCHER_SYSROOT}/${CMAKE_HOST_SYSTEM_PROCESSOR}-linux-gnu/libc")
    set (ENABLE_COMPILER_LAUNCHER_PROGRAM_DEFAULT ON)
else ()
    set (ENABLE_COMPILER_LAUNCHER_PROGRAM_DEFAULT OFF)
endif ()
option (ENABLE_COMPILER_LAUNCHER_PROGRAM "Build a program at configure time for the compiler launchers (relative source paths, limits of the heavy build check) instead of running shell scripts for every compile" ${ENABLE_COMPILER_LAUNCHER_PROGRAM_DEFAULT})

if (NOT ENABLE_COMPILER_LAUNCHER_PROGRAM OR NOT (ENABLE_BUILD_PATH_MAPPING OR ENABLE_CHECK_HEAVY_BUILDS))
    return ()
endif ()

# The real lld: LLD_PATH is a script that creates empty files with the dummy launchers of clang-tidy builds.
get_filename_component (COMPILER_LAUNCHER_COMPILER_DIR "${CMAKE_C_COMPILER}" DIRECTORY)
find_program (COMPILER_LAUNCHER_LLD NAMES "ld.lld-${COMPILER_VERSION_MAJOR}" "ld.lld" PATHS "${COMPILER_LAUNCHER_COMPILER_DIR}" NO_DEFAULT_PATH)
if (NOT COMPILER_LAUNCHER_LLD)
    find_program (COMPILER_LAUNCHER_LLD NAMES "ld.lld-${COMPILER_VERSION_MAJOR}" "ld.lld")
endif ()
if (NOT COMPILER_LAUNCHER_LLD)
    message (FATAL_ERROR "ENABLE_COMPILER_LAUNCHER_PROGRAM needs lld. Configure with -DENABLE_COMPILER_LAUNCHER_PROGRAM=0 to use the scripts instead.")
endif ()

set (COMPILER_LAUNCHER_SOURCE "${PROJECT_SOURCE_DIR}/cmake/compiler_launcher.c")
set (COMPILER_LAUNCHER_OUTPUT_DIR "${CMAKE_BINARY_DIR}/compiler_launchers")
set (COMPILER_LAUNCHER_NAMES relative_source_path prlimit_generic prlimit_sanitizers)
set_property (DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS "${COMPILER_LAUNCHER_SOURCE}")

set (COMPILER_LAUNCHER_COMMAND
    "${CMAKE_C_COMPILER}" --no-default-config
    "--target=${CMAKE_HOST_SYSTEM_PROCESSOR}-linux-gnu"
    "--sysroot=${COMPILER_LAUNCHER_SYSROOT}/${CMAKE_HOST_SYSTEM_PROCESSOR}-linux-gnu/libc"
    "--gcc-toolchain=${COMPILER_LAUNCHER_SYSROOT}"
    "--ld-path=${COMPILER_LAUNCHER_LLD}"
    # The sysroot has no libgcc_s / libgcc_eh, and the program does not unwind.
    -unwindlib=none
    -O2 -Wall -Wextra
    "-DSOURCE_DIR=\"${PROJECT_SOURCE_DIR}\""
    "-DLAUNCHER_DIR=\"${COMPILER_LAUNCHER_OUTPUT_DIR}\""
    "${COMPILER_LAUNCHER_SOURCE}"
    -o "${COMPILER_LAUNCHER_OUTPUT_DIR}/compiler_launcher")

# Rebuild only when the source or the command changes.
file (SHA256 "${COMPILER_LAUNCHER_SOURCE}" COMPILER_LAUNCHER_SOURCE_HASH)
string (SHA256 COMPILER_LAUNCHER_STAMP "${COMPILER_LAUNCHER_SOURCE_HASH} ${COMPILER_LAUNCHER_COMMAND}")
set (COMPILER_LAUNCHER_STAMP_FILE "${COMPILER_LAUNCHER_OUTPUT_DIR}/stamp")
set (COMPILER_LAUNCHER_OLD_STAMP "")
if (EXISTS "${COMPILER_LAUNCHER_STAMP_FILE}")
    file (READ "${COMPILER_LAUNCHER_STAMP_FILE}" COMPILER_LAUNCHER_OLD_STAMP)
endif ()

set (COMPILER_LAUNCHER_UP_TO_DATE 0)
if (COMPILER_LAUNCHER_OLD_STAMP STREQUAL COMPILER_LAUNCHER_STAMP)
    set (COMPILER_LAUNCHER_UP_TO_DATE 1)
    foreach (name compiler_launcher ${COMPILER_LAUNCHER_NAMES})
        if (NOT EXISTS "${COMPILER_LAUNCHER_OUTPUT_DIR}/${name}")
            set (COMPILER_LAUNCHER_UP_TO_DATE 0)
        endif ()
    endforeach ()
endif ()

if (NOT COMPILER_LAUNCHER_UP_TO_DATE)
    file (REMOVE_RECURSE "${COMPILER_LAUNCHER_OUTPUT_DIR}")
    file (MAKE_DIRECTORY "${COMPILER_LAUNCHER_OUTPUT_DIR}")
    execute_process (COMMAND ${COMPILER_LAUNCHER_COMMAND} RESULT_VARIABLE COMPILER_LAUNCHER_RESULT OUTPUT_VARIABLE COMPILER_LAUNCHER_LOG ERROR_VARIABLE COMPILER_LAUNCHER_LOG)
    if (COMPILER_LAUNCHER_RESULT EQUAL 0)
        foreach (name ${COMPILER_LAUNCHER_NAMES})
            file (CREATE_LINK "compiler_launcher" "${COMPILER_LAUNCHER_OUTPUT_DIR}/${name}" SYMBOLIC)
        endforeach ()
        # It must run on this host.
        execute_process (COMMAND "${COMPILER_LAUNCHER_OUTPUT_DIR}/relative_source_path" true RESULT_VARIABLE COMPILER_LAUNCHER_RESULT OUTPUT_VARIABLE COMPILER_LAUNCHER_LOG ERROR_VARIABLE COMPILER_LAUNCHER_LOG)
    endif ()
    if (NOT COMPILER_LAUNCHER_RESULT EQUAL 0)
        message (FATAL_ERROR "Cannot build the compiler launcher program (${COMPILER_LAUNCHER_RESULT}): ${COMPILER_LAUNCHER_LOG}\nConfigure with -DENABLE_COMPILER_LAUNCHER_PROGRAM=0 to use the scripts instead.")
    endif ()
    file (WRITE "${COMPILER_LAUNCHER_STAMP_FILE}" "${COMPILER_LAUNCHER_STAMP}")
endif ()

set (COMPILER_LAUNCHER_DIR "${COMPILER_LAUNCHER_OUTPUT_DIR}")
message (STATUS "Compiler launchers: ${COMPILER_LAUNCHER_DIR}")
