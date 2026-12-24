set(STRINGZILLA_SOURCE_DIR "${ClickHouse_SOURCE_DIR}/contrib/StringZilla")

# On Windows the weak definitions used by dynamic dispatch collide in COFF.
# Consumers use StringZilla's header-only implementation there.
if (OS_WINDOWS)
    add_library(_stringzilla INTERFACE)
    add_library(ch_contrib::stringzilla ALIAS _stringzilla)
    target_include_directories(_stringzilla SYSTEM INTERFACE "${STRINGZILLA_SOURCE_DIR}/include")
    target_compile_definitions(_stringzilla INTERFACE SZ_DYNAMIC_DISPATCH=0)
    return()
endif ()

set(STRINGZILLA_SOURCES
    runtime.c
    "${STRINGZILLA_SOURCE_DIR}/c/stringzilla/compare.c"
    "${STRINGZILLA_SOURCE_DIR}/c/stringzilla/find.c"
)
file(GLOB_RECURSE STRINGZILLA_HEADERS "${STRINGZILLA_SOURCE_DIR}/include/stringzilla/*.h" "${STRINGZILLA_SOURCE_DIR}/include/stringzilla/*.hpp")

add_library(_stringzilla ${STRINGZILLA_SOURCES} ${STRINGZILLA_HEADERS})
add_library(ch_contrib::stringzilla ALIAS _stringzilla)
target_include_directories(_stringzilla PRIVATE "${STRINGZILLA_SOURCE_DIR}/c")
target_include_directories(_stringzilla SYSTEM PUBLIC "${STRINGZILLA_SOURCE_DIR}/include")

if (ARCH_AMD64)
    target_compile_definitions(
            _stringzilla PRIVATE
            "SZ_USE_WESTMERE=1"
            "SZ_USE_GOLDMONT=1"
            "SZ_USE_HASWELL=1"
            "SZ_USE_SKYLAKE=1"
            "SZ_USE_ICELAKE=1"
            "SZ_USE_NEON=0"
            "SZ_USE_NEONAES=0"
            "SZ_USE_NEONSHA=0"
            "SZ_USE_SVE=0"
            "SZ_USE_SVE2=0"
            "SZ_USE_SVE2AES=0"
    )
elseif (ARCH_AARCH64)
    target_compile_definitions(
            _stringzilla PRIVATE
            "SZ_USE_WESTMERE=0"
            "SZ_USE_GOLDMONT=0"
            "SZ_USE_HASWELL=0"
            "SZ_USE_SKYLAKE=0"
            "SZ_USE_ICELAKE=0"
            "SZ_USE_NEON=1"
            "SZ_USE_NEONAES=1"
            "SZ_USE_NEONSHA=1"
            "SZ_USE_SVE=1"
            "SZ_USE_SVE2=1"
            "SZ_USE_SVE2AES=1"
    )
endif ()

# Consumers must use the same dispatch mode as the library.
target_compile_definitions(_stringzilla PUBLIC SZ_DYNAMIC_DISPATCH=1)
target_compile_definitions(_stringzilla PRIVATE "SZ_AVOID_LIBC=0")
target_compile_definitions(_stringzilla PRIVATE "SZ_DEBUG=0")
