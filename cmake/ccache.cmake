# Setup integration with ccache to speed up builds, see https://ccache.dev/

include(cmake/utils.cmake)

# Defensive programming: early return to avoid configuring any cache after we've set dummy launchers.
# If something includes this file by mistake after the first setup, it'd override the dummy launchers.
if(USING_DUMMY_LAUNCHERS)
    message(STATUS "Skipping cache integration a second time because dummy launchers are in use")
    return()
endif()

# Matches both ccache and sccache
if (CMAKE_CXX_COMPILER_LAUNCHER MATCHES "ccache" OR CMAKE_C_COMPILER_LAUNCHER MATCHES "ccache")
    # custom compiler launcher already defined, most likely because cmake was invoked with like "-DCMAKE_CXX_COMPILER_LAUNCHER=ccache" or
    # via environment variable --> respect setting and trust that the launcher was specified correctly
    message(STATUS "Using custom C compiler launcher: ${CMAKE_C_COMPILER_LAUNCHER}")
    message(STATUS "Using custom C++ compiler launcher: ${CMAKE_CXX_COMPILER_LAUNCHER}")
    return()
endif()

set(COMPILER_CACHE "auto" CACHE STRING "Speedup re-compilations using the caching tools; valid options are 'auto' (sccache, then ccache), 'ccache', 'sccache', or 'disabled'")

if(COMPILER_CACHE STREQUAL "auto")
    find_program (CCACHE_EXECUTABLE NAMES sccache ccache)
elseif(COMPILER_CACHE STREQUAL "ccache")
    find_program (CCACHE_EXECUTABLE ccache)
elseif(COMPILER_CACHE STREQUAL "sccache")
    find_program (CCACHE_EXECUTABLE sccache)
elseif(COMPILER_CACHE STREQUAL "disabled")
    message(STATUS "Using *ccache: no (disabled via configuration)")
    return()
else()
    message(${RECONFIGURE_MESSAGE_LEVEL} "The COMPILER_CACHE must be one of (auto|sccache|ccache|disabled), value: '${COMPILER_CACHE}'")
endif()


if (NOT CCACHE_EXECUTABLE)
    message(${RECONFIGURE_MESSAGE_LEVEL} "Using *ccache: no (Could not find find ccache or sccache. To significantly reduce compile times for the 2nd, 3rd, etc. build, it is highly recommended to install one of them. To suppress this message, run cmake with -DCOMPILER_CACHE=disabled)")
    return()
endif()

if (CCACHE_EXECUTABLE MATCHES "/ccache$")
    execute_process(COMMAND ${CCACHE_EXECUTABLE} "-V" OUTPUT_VARIABLE CCACHE_VERSION)
    string(REGEX REPLACE "ccache version ([0-9\\.]+).*" "\\1" CCACHE_VERSION ${CCACHE_VERSION})

    set (CCACHE_MINIMUM_VERSION 3.3)

    if (CCACHE_VERSION VERSION_LESS_EQUAL ${CCACHE_MINIMUM_VERSION})
        message(${RECONFIGURE_MESSAGE_LEVEL} "Using ccache: no (found ${CCACHE_EXECUTABLE} (version ${CCACHE_VERSION}), the minimum required version is ${CCACHE_MINIMUM_VERSION}")
        return()
    endif()

    message(STATUS "Using ccache: ${CCACHE_EXECUTABLE} (version ${CCACHE_VERSION})")

    # Enable depend mode (available since ccache 4.0). In this mode, ccache uses the compiler's
    # dependency file (.d) to track input files instead of its own source parser.
    # This is needed because ccache's built-in parser does not recognize C23 #embed directives,
    # so changes to files included via #embed would not invalidate the cache in direct mode.
    if (CCACHE_VERSION VERSION_GREATER_EQUAL "4.0")
        message(STATUS "Enabling ccache depend mode for correct #embed tracking")
        set(LAUNCHER env CCACHE_DEPEND=true ${CCACHE_EXECUTABLE})
    else()
        set(LAUNCHER ${CCACHE_EXECUTABLE})
    endif()

    # Work around a well-intended but unfortunate behavior of ccache 4.0 & 4.1 with
    # environment variable SOURCE_DATE_EPOCH. This variable provides an alternative
    # to source-code embedded timestamps (__DATE__/__TIME__) and therefore helps with
    # reproducible builds (*). SOURCE_DATE_EPOCH is set automatically by the
    # distribution, e.g. Debian. Ccache 4.0 & 4.1 incorporate SOURCE_DATE_EPOCH into
    # the hash calculation regardless they contain timestamps or not. This invalidates
    # the cache whenever SOURCE_DATE_EPOCH changes. As a fix, ignore SOURCE_DATE_EPOCH.
    #
    # (*) https://reproducible-builds.org/specs/source-date-epoch/
    if (CCACHE_VERSION VERSION_GREATER_EQUAL "4.0" AND CCACHE_VERSION VERSION_LESS "4.2")
        message(STATUS "Ignore SOURCE_DATE_EPOCH for ccache 4.0 / 4.1")
        set(LAUNCHER env -u SOURCE_DATE_EPOCH ${LAUNCHER})
    endif()
elseif(CCACHE_EXECUTABLE MATCHES "/sccache$")
    message(STATUS "Using sccache: ${CCACHE_EXECUTABLE}")
    set(LAUNCHER ${CCACHE_EXECUTABLE})

    option(ENABLE_SCCACHE_BASEDIRS "Share sccache entries with checkouts at other paths: give each compile SCCACHE_BASEDIRS, set to the source and build directories with ENABLE_BUILD_PATH_MAPPING and empty without it (needs sccache 0.21.0)" ON)
    option(ENABLE_SCCACHE_CI_CACHE "Read the sccache entries of ClickHouse CI (S3, anonymous, read-only) after a disk cache in the build directory, through an sccache server of this build directory (needs the sccache version of CI)" OFF)
    if (ENABLE_SCCACHE_BASEDIRS OR ENABLE_SCCACHE_CI_CACHE)
        execute_process(COMMAND "${CCACHE_EXECUTABLE}" --version OUTPUT_VARIABLE SCCACHE_VERSION ERROR_QUIET)
        string(REGEX MATCH "[0-9]+\\.[0-9]+\\.[0-9]+" SCCACHE_VERSION "${SCCACHE_VERSION}")
    endif()
    if (ENABLE_SCCACHE_BASEDIRS)
        if (SCCACHE_VERSION VERSION_LESS "0.21.0")
            message(STATUS "sccache base directories: off, sccache ${SCCACHE_VERSION} is older than 0.21.0")
        else()
            # The SCCACHE_BASEDIRS of a compile replaces the server's; an empty one turns them off for objects with absolute paths.
            if (ENABLE_BUILD_PATH_MAPPING)
                # The two directories that ENABLE_BUILD_PATH_MAPPING maps away.
                # With base directories, a hit in preprocessor cache mode restores the .d file of the checkout that filled it.
                set(SCCACHE_COMPILE_ENV "SCCACHE_BASEDIRS=${PROJECT_SOURCE_DIR}:${CMAKE_BINARY_DIR}" SCCACHE_DIRECT=false)
                message(STATUS "sccache base directories: ${PROJECT_SOURCE_DIR}:${CMAKE_BINARY_DIR}")
            else()
                set(SCCACHE_COMPILE_ENV "SCCACHE_BASEDIRS=")
                message(STATUS "sccache base directories: off, ENABLE_BUILD_PATH_MAPPING is off")
            endif()
            # nvcc has no path mapping.
            set(SCCACHE_CUDA_COMPILE_ENV "SCCACHE_BASEDIRS=")
        endif()
    endif()
    if (ENABLE_SCCACHE_CI_CACHE)
        set(SCCACHE_CI_SOCKET "${CMAKE_BINARY_DIR}/sccache-ci.sock")
        string(LENGTH "${SCCACHE_CI_SOCKET}" SCCACHE_CI_SOCKET_LENGTH)
        if (SCCACHE_VERSION VERSION_LESS "0.21.0")
            message(STATUS "sccache CI cache: off, sccache ${SCCACHE_VERSION} is older than 0.21.0")
        elseif (SCCACHE_CI_SOCKET_LENGTH GREATER 100)
            message(WARNING "sccache CI cache: off, the path of its server socket ${SCCACHE_CI_SOCKET} is longer than 100 characters")
        else()
            # An sccache server reads these when it starts, and the first compile starts it on this socket.
            # The local disk cache supports only one server at a time, so it is in the build directory too.
            set(SCCACHE_CI_ENV "SCCACHE_SERVER_UDS=${SCCACHE_CI_SOCKET}" "SCCACHE_DIR=${CMAKE_BINARY_DIR}/sccache-ci"
                SCCACHE_MULTILEVEL_CHAIN=disk,s3 SCCACHE_BUCKET=clickhouse-builds SCCACHE_S3_KEY_PREFIX=ccache/sccache
                SCCACHE_REGION=us-east-1 SCCACHE_S3_RW_MODE=READ_ONLY SCCACHE_S3_NO_CREDENTIALS=true
                SCCACHE_SKIP_CACHE_CHECK=1)
            list(APPEND SCCACHE_COMPILE_ENV ${SCCACHE_CI_ENV})
            list(APPEND SCCACHE_CUDA_COMPILE_ENV ${SCCACHE_CI_ENV})
            # sccache refuses SCCACHE_S3_NO_CREDENTIALS when these are set.
            set(SCCACHE_COMPILE_UNSET AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY)
            execute_process(COMMAND "${CMAKE_CXX_COMPILER}" --version OUTPUT_VARIABLE SCCACHE_CI_COMPILER_VERSION ERROR_QUIET)
            if (NOT SCCACHE_CI_COMPILER_VERSION MATCHES "ClickHouse/llvm-project")
                message(WARNING "sccache CI cache: ${CMAKE_CXX_COMPILER} is not the compiler of CI, so the cache of CI has no entries for this build. Configure a new build directory with the compiler of utils/download-ci-toolchain.sh")
            endif()
            # An sccache with another cache version, which is part of every key, finds no entries of CI.
            file(STRINGS "${PROJECT_SOURCE_DIR}/ci/docker/fasttest/Dockerfile" SCCACHE_CI_VERSION REGEX "^ARG SCCACHE_VERSION=")
            string(REGEX MATCH "[0-9]+\\.[0-9]+\\.[0-9]+" SCCACHE_CI_VERSION "${SCCACHE_CI_VERSION}")
            if (NOT SCCACHE_VERSION VERSION_EQUAL SCCACHE_CI_VERSION)
                message(WARNING "sccache CI cache: sccache ${SCCACHE_VERSION} is not the version of CI (${SCCACHE_CI_VERSION}), so the cache of CI may have no entries for this build. Use that version, for example with -DCCACHE_EXECUTABLE=<path to its sccache>")
            endif()
            message(STATUS "sccache CI cache: s3://clickhouse-builds/ccache/sccache (read-only), server socket ${SCCACHE_CI_SOCKET}")
        endif()
    endif()
    set(SCCACHE_ENV_UNSET_ARGS)
    foreach (name IN LISTS SCCACHE_COMPILE_UNSET)
        list(APPEND SCCACHE_ENV_UNSET_ARGS -u ${name})
    endforeach()
    if (SCCACHE_COMPILE_ENV)
        set(LAUNCHER env ${SCCACHE_ENV_UNSET_ARGS} ${SCCACHE_COMPILE_ENV} ${CCACHE_EXECUTABLE})
    endif()
    if (SCCACHE_CUDA_COMPILE_ENV)
        set(SCCACHE_CUDA_LAUNCHER_ENV env ${SCCACHE_ENV_UNSET_ARGS} ${SCCACHE_CUDA_COMPILE_ENV})
    endif()
endif()

set (CMAKE_CXX_COMPILER_LAUNCHER ${LAUNCHER} ${CMAKE_CXX_COMPILER_LAUNCHER})
set (CMAKE_C_COMPILER_LAUNCHER ${LAUNCHER} ${CMAKE_C_COMPILER_LAUNCHER})
set (CMAKE_CUDA_COMPILER_LAUNCHER ${SCCACHE_CUDA_LAUNCHER_ENV} ${CCACHE_EXECUTABLE} ${CMAKE_CUDA_COMPILER_LAUNCHER})
