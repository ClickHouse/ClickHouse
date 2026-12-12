add_compile_options("$<$<OR:$<COMPILE_LANGUAGE:C>,$<COMPILE_LANGUAGE:CXX>>:${COVERAGE_FLAGS}>")

if (USE_CLANG_TIDY)
    set (CMAKE_CXX_CLANG_TIDY "${CLANG_TIDY_PATH}")
endif ()

include(${ClickHouse_SOURCE_DIR}/cmake/split_debug_symbols.cmake)

# The `clickhouse` binary is a multi purpose tool that contains multiple execution modes (client, server, etc.),
# So client/server/... is just a symlink to `clickhouse` binary.
#
# But, there are several components that requires extra libraries, like keeper
# requires NuRaft, that regular binary does not requires, so you can disable
# compilation of this components.
#
# If you do not know what modes you need, turn then all.
option (ENABLE_CLICKHOUSE_ALL "Enable all ClickHouse modes by default" ON)

# https://presentations.clickhouse.com/matemarketing_2020/
option (ENABLE_CLICKHOUSE_GIT_IMPORT "A tool to analyze Git repositories" ${ENABLE_CLICKHOUSE_ALL})

# Three tools that are POSIX system administration and nothing else: `su` sets the user and group
# ids and reads `/etc/passwd`, `docker-init` does the same plus `/etc/group`, and `install` creates
# hard links and changes ownership. None has a Windows counterpart worth writing - the port there
# covers `clickhouse-client` and `clickhouse-local`, which are not installed by `clickhouse install`.
#
# The server is *not* in this list: `clickhouse-local` links `clickhouse-server-lib`, so it has to
# build regardless. The `server` mode itself cannot run on Windows (its startup goes through
# `BaseDaemon`, which needs POSIX signals and `fork`), so `main.cpp` rejects it with a clear
# message and the `clickhouse-server` alias is not installed there.
option (ENABLE_CLICKHOUSE_INSTALL "Install ClickHouse without .deb/.rpm/.tgz packages" ${ENABLE_CLICKHOUSE_ALL})
option (ENABLE_CLICKHOUSE_SU "A tool similar to 'su'" ${ENABLE_CLICKHOUSE_ALL})
option (ENABLE_CLICKHOUSE_DOCKER_INIT "Entrypoint for the official Docker image" ${ENABLE_CLICKHOUSE_ALL})

if (OS_WINDOWS)
    set (ENABLE_CLICKHOUSE_INSTALL OFF)
    set (ENABLE_CLICKHOUSE_SU OFF)
    set (ENABLE_CLICKHOUSE_DOCKER_INIT OFF)
endif ()

option (ENABLE_CLICKHOUSE_KEEPER "ClickHouse alternative to ZooKeeper" ${ENABLE_CLICKHOUSE_ALL})

option (ENABLE_CLICKHOUSE_KEEPER_CONVERTER "Util allows to convert ZooKeeper logs and snapshots into clickhouse-keeper snapshot" ${ENABLE_CLICKHOUSE_ALL})

option (ENABLE_CLICKHOUSE_KEEPER_CLIENT "ClickHouse Keeper Client" ${ENABLE_CLICKHOUSE_ALL})

if (NOT ENABLE_NURAFT)
    # RECONFIGURE_MESSAGE_LEVEL should not be used here,
    # since ENABLE_NURAFT is set to OFF for FreeBSD and Darwin.
    message (STATUS "clickhouse-keeper and clickhouse-keeper-converter will not be built (lack of NuRaft)")
    set(ENABLE_CLICKHOUSE_KEEPER OFF)
    set(ENABLE_CLICKHOUSE_KEEPER_CONVERTER OFF)
endif()

message(STATUS "ClickHouse extra components:")

if (ENABLE_CLICKHOUSE_SELF_EXTRACTING)
    message(STATUS "Self-extracting executable: ON")
else()
    message(STATUS "Self-extracting executable: OFF")
endif()

if (ENABLE_CLICKHOUSE_KEEPER_CONVERTER AND NOT OS_WINDOWS)
    message(STATUS "ClickHouse keeper-converter mode: ON")
else()
    message(STATUS "ClickHouse keeper-converter mode: OFF")
endif()

if (ENABLE_CLICKHOUSE_KEEPER)
    message(STATUS "ClickHouse Keeper: ON")
else()
    message(STATUS "ClickHouse Keeper: OFF")
endif()

if (ENABLE_CLICKHOUSE_KEEPER_CLIENT AND NOT OS_WINDOWS)
    message(STATUS "ClickHouse keeper-client mode: ON")
else()
    message(STATUS "ClickHouse keeper-client mode: OFF")
endif()

configure_file (config_tools.h.in ${CONFIG_INCLUDE_PATH}/config_tools.h)

macro(clickhouse_target_link_split_lib target name)
    target_link_libraries(${target} PRIVATE clickhouse-${name}-lib)
endmacro()

macro(clickhouse_program_add_library name)
    string(TOUPPER ${name} name_uc)
    string(REPLACE "-" "_" name_uc ${name_uc})

    # Some dark magic
    set(CLICKHOUSE_${name_uc}_SOURCES ${CLICKHOUSE_${name_uc}_SOURCES} PARENT_SCOPE)
    set(CLICKHOUSE_${name_uc}_LINK ${CLICKHOUSE_${name_uc}_LINK} PARENT_SCOPE)
    set(CLICKHOUSE_${name_uc}_INCLUDE ${CLICKHOUSE_${name_uc}_INCLUDE} PARENT_SCOPE)

    add_library(clickhouse-${name}-lib ${CLICKHOUSE_${name_uc}_SOURCES})

    set(_link ${CLICKHOUSE_${name_uc}_LINK}) # can't use ${} in if()
    if(_link)
        target_link_libraries(clickhouse-${name}-lib PRIVATE ${CLICKHOUSE_${name_uc}_LINK})
    endif()

    target_include_directories (clickhouse-${name}-lib PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
    set(_include ${CLICKHOUSE_${name_uc}_INCLUDE}) # can't use ${} in if()
    if (_include)
        target_include_directories(clickhouse-${name}-lib ${CLICKHOUSE_${name_uc}_INCLUDE})
    endif()
endmacro()

macro(clickhouse_program_add name)
    clickhouse_program_add_library(${name})
endmacro()

add_subdirectory (benchmark)
add_subdirectory (check-marks)
add_subdirectory (checksum-for-compressed-block)
add_subdirectory (client)
add_subdirectory (compressor)
add_subdirectory (disks)
if (ENABLE_CLICKHOUSE_DOCKER_INIT)
    add_subdirectory (docker-init)
endif ()
add_subdirectory (extract-from-config)
add_subdirectory (format)
add_subdirectory (git-import)
if (ENABLE_CLICKHOUSE_INSTALL)
    add_subdirectory (install)
endif ()
add_subdirectory (keeper-bench)
add_subdirectory (keeper-data-dumper)
add_subdirectory (keeper-utils)
add_subdirectory (local)
if (OS_LINUX)
    add_subdirectory (metrics-agent)
endif()
add_subdirectory (obfuscator)
add_subdirectory (oom-canary)
add_subdirectory (packed-io)
add_subdirectory (server)
add_subdirectory (static-files-disk-uploader)
if (ENABLE_CLICKHOUSE_SU)
    add_subdirectory (su)
endif ()
add_subdirectory (zookeeper-dump-tree)
add_subdirectory (zookeeper-remove-by-list)
if (ENABLE_CLICKHOUSE_KEEPER_CONVERTER)
    add_subdirectory (keeper-converter)
endif()

if (ENABLE_CLICKHOUSE_KEEPER_CLIENT)
    add_subdirectory (keeper-client)
endif()

if (ENABLE_CLICKHOUSE_KEEPER)
    add_subdirectory (keeper)
endif()

if (ENABLE_CLICKHOUSE_SELF_EXTRACTING AND NOT ENABLE_DUMMY_LAUNCHERS)
    add_subdirectory (self-extracting)
endif ()

clickhouse_add_executable (clickhouse main.cpp)

# A library that prevents usage of several functions from libc.
# With musl, every executable already has it: see cmake/linux/default_libs.cmake.
if (ARCH_AMD64 AND OS_LINUX AND NOT OS_ANDROID AND NOT USE_MUSL)
    set (HARMFUL_LIB harmful)
endif ()

target_link_libraries (clickhouse PRIVATE clickhouse_common_io ${HARMFUL_LIB})
target_include_directories (clickhouse PRIVATE ${CMAKE_CURRENT_BINARY_DIR})

# Place the functions that run at startup next to each other, in the order of their first execution
# (generated by utils/startup-symbol-order). With a cold page cache, the startup then reads a small
# contiguous part of the code instead of faulting in pages all over it.
if (OS_LINUX AND NOT SANITIZE)
    set (ENABLE_STARTUP_SYMBOL_ORDERING_DEFAULT ON)
else ()
    set (ENABLE_STARTUP_SYMBOL_ORDERING_DEFAULT OFF)
endif ()
option (ENABLE_STARTUP_SYMBOL_ORDERING "Place the functions that run at startup next to each other" ${ENABLE_STARTUP_SYMBOL_ORDERING_DEFAULT})
if (ENABLE_STARTUP_SYMBOL_ORDERING)
    set (STARTUP_SYMBOL_ORDER_FILE "${CMAKE_CURRENT_SOURCE_DIR}/startup_symbol_order.txt")
    # Symbols of the file that are not in the binary (renamed or removed since it was generated) are ignored.
    target_link_options (clickhouse PRIVATE
        "LINKER:--symbol-ordering-file=${STARTUP_SYMBOL_ORDER_FILE}"
        "LINKER:--no-warn-symbol-ordering")
    set_property (TARGET clickhouse APPEND PROPERTY LINK_DEPENDS "${STARTUP_SYMBOL_ORDER_FILE}")

    # `--symbol-ordering-file` takes exact names, but ThinLTO renames the local functions that it promotes to
    # `<name>.llvm.<hash of the module>`. The hash changes with every change of the module and with the build
    # configuration (e.g. with the debug info), so in any other build these names of the list do not exist.
    # So the list is also given to `lld` as a temporal profile: its startup sort matches the functions by the
    # name without the suffix, and places them right after the functions of the symbol ordering file.
    # It replaces the sort by the call graph of a PGO profile, so it is off in a build with a PGO profile.
    if (LINKER_IS_LLD AND NOT CLICKHOUSE_PGO_PROFILE_PATH)
        set (STARTUP_SYMBOL_ORDER_PROFILE "${CMAKE_CURRENT_BINARY_DIR}/startup_symbol_order.proftext")
        set (STARTUP_SYMBOL_ORDER_PROFILE_SCRIPT "${ClickHouse_SOURCE_DIR}/utils/startup-symbol-order/make_profile.cmake")
        add_custom_command (
            OUTPUT "${STARTUP_SYMBOL_ORDER_PROFILE}"
            COMMAND "${CMAKE_COMMAND}"
                "-DINPUT=${STARTUP_SYMBOL_ORDER_FILE}"
                "-DOUTPUT=${STARTUP_SYMBOL_ORDER_PROFILE}"
                -P "${STARTUP_SYMBOL_ORDER_PROFILE_SCRIPT}"
            DEPENDS "${STARTUP_SYMBOL_ORDER_FILE}" "${STARTUP_SYMBOL_ORDER_PROFILE_SCRIPT}"
            COMMENT "Converting the startup symbol order to a temporal profile"
            VERBATIM)
        add_custom_target (startup_symbol_order_profile DEPENDS "${STARTUP_SYMBOL_ORDER_PROFILE}")
        add_dependencies (clickhouse startup_symbol_order_profile)
        target_link_options (clickhouse PRIVATE
            "LINKER:--irpgo-profile=${STARTUP_SYMBOL_ORDER_PROFILE}"
            "LINKER:--bp-startup-sort=function")
        set_property (TARGET clickhouse APPEND PROPERTY LINK_DEPENDS "${STARTUP_SYMBOL_ORDER_PROFILE}")
    endif ()
endif ()

# Start `.text` at a multiple of 2 MiB, so that a change of the size of the read-only data in front of it
# does not move the code relative to the 2 MiB boundaries (see `text_alignment.ld`).
# The linker script relies on `lld`. Sanitizer and coverage builds are not used to measure performance.
if (OS_LINUX AND (ARCH_AMD64 OR ARCH_AARCH64) AND LINKER_IS_LLD AND NOT SANITIZE AND NOT SANITIZE_COVERAGE AND NOT WITH_COVERAGE)
    target_sources (clickhouse PRIVATE text_alignment.S)
    target_link_options (clickhouse PRIVATE "LINKER:-T,${CMAKE_CURRENT_SOURCE_DIR}/text_alignment.ld")
    set_property (TARGET clickhouse APPEND PROPERTY LINK_DEPENDS "${CMAKE_CURRENT_SOURCE_DIR}/text_alignment.ld")
endif ()

if (ENABLE_CLICKHOUSE_KEEPER)
    clickhouse_target_link_split_lib(clickhouse keeper)
endif()
if (ENABLE_CLICKHOUSE_KEEPER_CONVERTER)
    clickhouse_target_link_split_lib(clickhouse keeper-converter)
endif()
if (ENABLE_CLICKHOUSE_KEEPER_CLIENT)
    clickhouse_target_link_split_lib(clickhouse keeper-client)
endif()
if (ENABLE_CLICKHOUSE_INSTALL)
    clickhouse_target_link_split_lib(clickhouse install)
endif ()

macro(clickhouse_program_alias alias)
    if (NOT OS_WINDOWS)
        message(STATUS "Adding alias ${alias}")
        add_custom_command (TARGET clickhouse POST_BUILD COMMAND ${CMAKE_COMMAND} -E create_symlink clickhouse ${alias})
    endif ()
endmacro()

set (CLICKHOUSE_BUNDLE)
function(clickhouse_program_link name lib_name)
    clickhouse_target_link_split_lib(clickhouse ${lib_name})
    # On Windows the symlink aliases are skipped: a symlink to bare `clickhouse` does not resolve
    # (the binary is `clickhouse.exe`), and an extensionless file is not executable there anyway.
    # The Windows entry points are `clickhouse.exe <mode>`, or a copy of the binary named
    # `clickhouse-<mode>.exe` - `main.cpp` reads the mode from `argv[0]` with the directory and
    # the `.exe` suffix stripped.
    if (NOT OS_WINDOWS)
        add_custom_command (TARGET clickhouse POST_BUILD COMMAND ${CMAKE_COMMAND} -E create_symlink clickhouse ${name})
    endif ()

    foreach(alias ${ARGN})
        clickhouse_program_alias(${alias})
    endforeach()
endfunction()

if (ENABLE_CLICKHOUSE_SELF_EXTRACTING)
    list(APPEND CLICKHOUSE_BUNDLE self-extracting)
endif ()

clickhouse_program_link(clickhouse-benchmark benchmark)
clickhouse_program_link(clickhouse-check-marks check-marks)
clickhouse_program_link(clickhouse-checksum-for-compressed-block checksum-for-compressed-block)
clickhouse_program_link(clickhouse-client client chc)
clickhouse_program_link(clickhouse-compressor compressor)
clickhouse_program_link(clickhouse-disks disks)
if (ENABLE_CLICKHOUSE_DOCKER_INIT)
    clickhouse_program_link(clickhouse-docker-init docker-init)
endif ()
clickhouse_program_link(clickhouse-extract-from-config extract-from-config)
clickhouse_program_link(clickhouse-format format)
if (NOT OS_WINDOWS)
    clickhouse_program_link(clickhouse-git-import git-import)
endif ()
clickhouse_program_link(clickhouse-local local chl ch)
clickhouse_program_link(clickhouse-obfuscator obfuscator)
clickhouse_program_link(clickhouse-oom-canary oom-canary)
clickhouse_program_link(clickhouse-packed-io packed-io)
if (OS_WINDOWS)
    # The server does not run on Windows (see the comment at the top of this file), so only link
    # `clickhouse-server-lib` (`clickhouse-local` needs it) without creating the alias.
    clickhouse_target_link_split_lib(clickhouse server)
else ()
    clickhouse_program_link(clickhouse-server server)
endif ()
clickhouse_program_link(clickhouse-static-files-disk-uploader static-files-disk-uploader)
if (ENABLE_CLICKHOUSE_SU)
    clickhouse_program_link(clickhouse-su su)
endif ()
clickhouse_program_link(clickhouse-zookeeper-dump-tree zookeeper-dump-tree)
clickhouse_program_link(clickhouse-zookeeper-remove-by-list zookeeper-remove-by-list)

if (TARGET ch_contrib::nuraft)
    clickhouse_program_link(clickhouse-keeper-data-dumper keeper-data-dumper)
    clickhouse_program_link(clickhouse-keeper-utils keeper-utils)
endif ()

if (TARGET ch_contrib::rapidjson AND TARGET ch_contrib::nuraft)
    clickhouse_program_link(clickhouse-keeper-bench keeper-bench)
endif ()

if (ENABLE_CLICKHOUSE_KEEPER)
    # `Keeper` uses `BaseDaemon` and cannot run on Windows. Keep building its libraries when needed,
    # but do not create the multi-call `clickhouse-keeper` alias there.
    if (NOT BUILD_STANDALONE_KEEPER AND NOT OS_WINDOWS)
        add_custom_command (TARGET clickhouse POST_BUILD COMMAND ${CMAKE_COMMAND} -E create_symlink clickhouse clickhouse-keeper)
    endif()

    # otherwise we don't build keeper
    if (BUILD_STANDALONE_KEEPER)
        list(APPEND CLICKHOUSE_BUNDLE clickhouse-keeper)
    endif()
endif ()
if (ENABLE_CLICKHOUSE_KEEPER_CONVERTER AND NOT OS_WINDOWS)
    add_custom_command (TARGET clickhouse POST_BUILD COMMAND ${CMAKE_COMMAND} -E create_symlink clickhouse clickhouse-keeper-converter)
endif ()
if (ENABLE_CLICKHOUSE_KEEPER_CLIENT AND NOT OS_WINDOWS)
    if (NOT BUILD_STANDALONE_KEEPER)
        add_custom_command (TARGET clickhouse POST_BUILD COMMAND ${CMAKE_COMMAND} -E create_symlink clickhouse clickhouse-keeper-client)
    endif ()
endif ()

add_custom_target (clickhouse-bundle ALL DEPENDS ${CLICKHOUSE_BUNDLE})

if (OS_COSMOPOLITAN)
    # What the `cosmocc` compiler wrapper does after the link (see cmake/cosmopolitan/toolchain-common.cmake).
    #
    # `fixupobj` patches the linked executable in place: on aarch64 it makes the code take the thread
    # pointer from the register that Cosmopolitan Libc keeps it in. The result, `clickhouse`, is an
    # ELF executable that runs on Linux.
    #
    # `apelink` makes the Actually Portable Executable out of it, `clickhouse.com`: one file for
    # Linux, macOS, Windows, FreeBSD, OpenBSD and NetBSD. It takes the executables of several
    # architectures: run it by hand over the `clickhouse` of an x86_64 and of an aarch64 build
    # directory to get one file for both.
    #
    # The loader for macOS on Apple Silicon is a C source that the file carries and compiles on the
    # first run there. `apelink` takes it only along with an aarch64 executable.
    #
    # The tools of the toolchain are Actually Portable Executables themselves, which the kernel runs
    # only through a shell (or with `binfmt_misc` set up).
    set (COSMO_APELINK_LOADERS -l "${COSMO_BIN_DIR}/ape-x86_64.elf" -l "${COSMO_BIN_DIR}/ape-aarch64.elf")
    if (ARCH_AARCH64)
        list (APPEND COSMO_APELINK_LOADERS -M "${COSMO_BIN_DIR}/ape-m1.c")
    endif ()

    add_custom_command (TARGET clickhouse POST_BUILD
        COMMAND /bin/sh "${COSMO_BIN_DIR}/fixupobj" clickhouse
        COMMAND /bin/sh "${COSMO_BIN_DIR}/apelink" ${COSMO_APELINK_LOADERS} -o clickhouse.com clickhouse
        COMMENT "Making the Actually Portable Executable clickhouse.com" VERBATIM)
endif ()

if (USE_BINARY_HASH)
    add_dependencies(clickhouse hash-binary)
    # The section for the hash is reserved at link time and filled in place by `hash-binary --write-section`.
    target_sources(clickhouse PRIVATE binary_hash_section.S)

    # When cross-compiling, use the native-built hash-binary; otherwise use the regular build output
    if (CMAKE_CROSSCOMPILING)
        set(HASH_BINARY_PATH "${PROJECT_BINARY_DIR}/native/utils/hash-binary/hash-binary")
    else()
        set(HASH_BINARY_PATH "$<TARGET_FILE:hash-binary>")
    endif()

    add_custom_command(TARGET clickhouse POST_BUILD
        COMMAND ${HASH_BINARY_PATH} --write-section clickhouse > hash 2> /dev/null
        COMMENT "Writing hash of clickhouse binary to section '.clickhouse.hash'" VERBATIM)

    if (NOT CMAKE_CROSSCOMPILING)
        add_custom_command(TARGET clickhouse POST_BUILD
            COMMAND ${CMAKE_COMMAND} -E echo "Verifying hash-binary utility matches clickhouse hash-binary..."
            COMMAND sh -c "./clickhouse hash-binary > hash.verify && diff -u hash hash.verify || (echo 'ERROR: hash-binary utility output does not match clickhouse hash-binary' && exit 1)"
            COMMAND ${CMAKE_COMMAND} -E rm hash.verify
            COMMENT "Verifying hash-binary output matches clickhouse hash-binary" VERBATIM)
    endif()
endif()

if (CHECK_LARGE_OBJECT_SIZES)
    add_custom_command(TARGET clickhouse POST_BUILD
        COMMAND "${CMAKE_SOURCE_DIR}/utils/check-large-objects.sh" "${CMAKE_BINARY_DIR}")
endif ()

if (SPLIT_DEBUG_SYMBOLS)
    clickhouse_split_debug_symbols(TARGET clickhouse DESTINATION_DIR ${CMAKE_CURRENT_BINARY_DIR}/${SPLIT_DEBUG_SYMBOLS_DIR} BINARY_PATH clickhouse)
endif()

if (BUILD_STRIPPED_BINARY)
    add_custom_target(clickhouse-stripped ALL
        COMMAND "${STRIP_PATH}" -o "${CMAKE_CURRENT_BINARY_DIR}/clickhouse-stripped" --strip-debug --remove-section=.comment --remove-section=.note "${CMAKE_CURRENT_BINARY_DIR}/clickhouse"
        DEPENDS clickhouse
        COMMENT "Stripping clickhouse binary" VERBATIM)
endif()

if (ENABLE_TESTS)
    set (CLICKHOUSE_UNIT_TESTS_TARGETS unit_tests_dbms unit_tests_wyrd)
    add_custom_target (clickhouse-tests ALL DEPENDS ${CLICKHOUSE_UNIT_TESTS_TARGETS})
    add_dependencies(clickhouse-bundle clickhouse-tests)
endif()

# FIXME: This should be at the end, to avoid using symbols from chdig if there
# are the same in one of contribs (the problem was with lz4)
if (TARGET ch_rust::chdig)
    target_link_libraries (clickhouse PRIVATE ch_rust::chdig)

    clickhouse_program_alias(clickhouse-chdig)
    clickhouse_program_alias(chdig)
endif ()
