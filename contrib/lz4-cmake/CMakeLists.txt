# lz4 is the main compression method, cannot be disabled.

set (LIBRARY_DIR "${ClickHouse_SOURCE_DIR}/contrib/lz4")
set (SRCS
    "${LIBRARY_DIR}/lib/lz4.c"
    "${LIBRARY_DIR}/lib/lz4hc.c"
    "${LIBRARY_DIR}/lib/lz4frame.c"
    "${LIBRARY_DIR}/lib/xxhash.c"
)

add_library (_lz4 ${SRCS})
add_library (ch_contrib::lz4 ALIAS _lz4)

target_compile_definitions (_lz4 PRIVATE LZ4_FAST_DEC_LOOP=1)

if(ARCH_S390X)
    target_compile_definitions(_lz4 PRIVATE LZ4_STATIC_LINKING_ONLY_ENDIANNESS_INDEPENDENT_OUTPUT)
endif()

# Fuzzers check lz4 for undefined behavior as well, as a part of third-party code (see `contrib/CMakeLists.txt`).
if ((SANITIZE STREQUAL "undefined" OR SANITIZE STREQUAL "address,undefined") AND NOT ENABLE_FUZZING)
    target_compile_options (_lz4 PRIVATE -fno-sanitize=undefined)
endif ()
# SYSTEM so that the bundled legacy xxhash.h does not shadow contrib/xxHash for consumers
# that use both (plain -I directories are searched before every -isystem directory).
target_include_directories(_lz4 SYSTEM PUBLIC "${LIBRARY_DIR}/lib")
