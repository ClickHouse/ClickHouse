# misa77 - an LZ codec that puts decompression speed first.
# Upstream: https://github.com/welcome-to-the-sunny-side/misa77

option (ENABLE_MISA77 "Enable misa77" ${ENABLE_LIBRARIES})

# misa77 requires a little-endian 64-bit target: its streams are read and written as little-endian words.
if (NOT ENABLE_MISA77 OR ARCH_S390X OR ARCH_WASM)
    message (STATUS "Not using misa77")
    return()
endif()

# This is a curated build: misa77's own CMakeLists.txt pins `-march` per file, and builds a command-line tool, tests and
# experimental compressors that ClickHouse does not use.
#
# Upstream compiles its codecs once per instruction set (`src/isa/target_*.cpp`) and chooses between the copies at run
# time. On x86-64 this only works if the linker loads the SSE2 object before the AVX2 one and LTO is off: the code that
# both objects share under the same symbol names (inline helpers, members of `std::vector`) must come from the object
# built for the baseline, or the SSE2 path executes AVX2 instructions. The linker gives no such guarantee for the
# members of a static library, and ClickHouse is built with ThinLTO.
#
# A ClickHouse binary has a fixed minimal instruction set (`X86_ARCH_LEVEL`), so exactly one copy is built here, the
# best one that the whole binary may use, and `dispatch.cpp` replaces upstream's `src/compress.cpp` and
# `src/decompress.cpp`, which choose at run time.
set (LIBRARY_DIR "${ClickHouse_SOURCE_DIR}/contrib/misa77")
set (SRC_DIR "${LIBRARY_DIR}/src")

if (SANITIZE STREQUAL "memory")
    # MemorySanitizer does not follow bytes through the byte-shuffle instructions precisely (see contrib/zxc-cmake),
    # and misa77 copies with whole vectors, so the copy without SIMD is used.
    set (MISA77_VARIANT "portable")
elseif (ARCH_AMD64 AND X86_ARCH_LEVEL VERSION_GREATER_EQUAL 3)
    # x86-64-v3 has all of AVX2, BMI1, BMI2 and LZCNT, which the AVX2 copy needs.
    set (MISA77_VARIANT "avx2")
elseif (ARCH_AMD64)
    set (MISA77_VARIANT "sse2")
elseif (ARCH_AARCH64)
    set (MISA77_VARIANT "neon")
else ()
    set (MISA77_VARIANT "portable")
endif ()

set (SRCS
    "${SRC_DIR}/isa/target_${MISA77_VARIANT}.cpp"
    "${CMAKE_CURRENT_SOURCE_DIR}/dispatch.cpp"
)

# The decoders have hand-written assembly kernels for x86-64 and AArch64, and equivalent C++ loops. Sanitizers do not
# see what assembly does with memory, so sanitizer builds (which is also what the fuzzers are) run the C++ loops.
# The kernels are used on Linux only: that is where they were checked, with corrupted streams in buffers that end at
# inaccessible pages. Other systems run the C++ loops.
set (MISA77_ASM_KERNELS 0)
if (NOT SANITIZE AND OS_LINUX)
    if (MISA77_VARIANT STREQUAL "avx2" OR MISA77_VARIANT STREQUAL "sse2")
        set (MISA77_ASM_KERNELS 1)
        foreach (FORMAT light heavy entropy)
            list (APPEND SRCS "${SRC_DIR}/decompressor_zoo/${FORMAT}_safe_kernels/x86_64_${MISA77_VARIANT}.S")
        endforeach ()
    elseif (MISA77_VARIANT STREQUAL "neon")
        set (MISA77_ASM_KERNELS 1)
        foreach (FORMAT light heavy entropy)
            list (APPEND SRCS "${SRC_DIR}/decompressor_zoo/${FORMAT}_safe_kernels/aarch64_neon.S")
        endforeach ()
    endif ()
endif ()

add_library (_misa77 ${SRCS})

target_include_directories (_misa77 PRIVATE "${SRC_DIR}")
target_include_directories (_misa77 SYSTEM PUBLIC "${LIBRARY_DIR}/include")

target_compile_definitions (_misa77 PRIVATE "MISA77_VARIANT=${MISA77_VARIANT}")
if (MISA77_ASM_KERNELS)
    target_compile_definitions (_misa77 PRIVATE MISA77_ASM_KERNELS=1)
endif ()

message (STATUS "Using misa77: variant ${MISA77_VARIANT}, assembly kernels ${MISA77_ASM_KERNELS}")

add_library (ch_contrib::misa77 ALIAS _misa77)
