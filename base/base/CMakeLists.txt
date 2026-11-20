add_compile_options("$<$<OR:$<COMPILE_LANGUAGE:C>,$<COMPILE_LANGUAGE:CXX>>:${COVERAGE_FLAGS}>")

if (USE_CLANG_TIDY)
    set (CMAKE_CXX_CLANG_TIDY "${CLANG_TIDY_PATH}")
endif ()

configure_file(GitHash.cpp.in GitHash.generated.cpp)
# Changes with every commit, see NO_LTO_COMPILE_OPTIONS.
set_source_files_properties(${CMAKE_CURRENT_BINARY_DIR}/GitHash.generated.cpp PROPERTIES COMPILE_OPTIONS "${NO_LTO_COMPILE_OPTIONS}")

set (SRCS
    argsToConfig.cpp
    cgroupsv2.cpp
    coverage.cpp
    demangle.cpp
    Decimal.cpp
    getAvailableMemoryAmount.cpp
    getCPUDataCacheSize.cpp
    getFQDNOrHostName.cpp
    getL2CacheSize.cpp
    getMemoryAmount.cpp
    getPageSize.cpp
    getThreadId.cpp
    int8_to_string.cpp
    itoa.cpp
    JSON.cpp
    mremap.cpp
    openpty.cpp
    phdr_cache.cpp
    preciseExp10.cpp
    shift10.cpp
    sleep.cpp
    terminalColors.cpp
    errnoToString.cpp
    safeExit.cpp
    throwError.cpp
    Numa.cpp
    GitHash.generated.cpp
    wide_integer_to_string.cpp
)

# The UBSan runtime of a CFI diagnostic build lists modules through `dl_iterate_phdr` with a callback that has no CFI type.
if (ENABLE_CFI_DIAGNOSTICS)
    set_source_files_properties (phdr_cache.cpp PROPERTIES COMPILE_OPTIONS "-fno-sanitize=cfi-icall")
endif ()

add_library (common ${SRCS})

if (WITH_COVERAGE)
    target_compile_definitions(common PUBLIC WITH_COVERAGE=1)
else ()
    target_compile_definitions(common PUBLIC WITH_COVERAGE=0)
endif ()

if (WITH_COVERAGE_DEPTH)
    target_compile_definitions(common PUBLIC WITH_COVERAGE_DEPTH=1)
else ()
    target_compile_definitions(common PUBLIC WITH_COVERAGE_DEPTH=0)
endif ()

if (TARGET ch_contrib::crc32_s390x)
    target_link_libraries(common PUBLIC ch_contrib::crc32_s390x)
endif()

if (TARGET ch_contrib::silk_fibers)
    target_link_libraries(common PRIVATE ch_contrib::silk_fibers)
    target_compile_definitions(common PRIVATE USE_SILK=1)
else()
    target_compile_definitions(common PRIVATE USE_SILK=0)
endif()

target_include_directories(common PUBLIC .. "${CMAKE_CURRENT_BINARY_DIR}/..")

target_link_libraries (common
    PUBLIC
        ch_contrib::cityhash
        boost::headers_only
        boost::system
        Poco::Net
        Poco::Net::SSL
        Poco::Util
        Poco::Foundation
        ch_contrib::replxx
        ch_contrib::cctz
        ch_contrib::fmt
        ch_contrib::magic_enum
)

if (ENABLE_TESTS)
    add_subdirectory (tests)
endif ()
