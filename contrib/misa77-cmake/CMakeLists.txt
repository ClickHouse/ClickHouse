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
#
# The levels 1 to 5 do not write the light format of misa77, but a changed one, light2: long matches, distances from
# 16 bytes, control records of a fixed size. Its compressors and its decoder are changed copies of upstream's files of
# the light format, in the `light2` directory (see `light2/light2_format.h`), and `dispatch.cpp` calls them. They use
# upstream's helpers (`util.h`, `isa/lib_*.h`, `suffix/sais.h`) from the submodule. Upstream's code of the light format
# is still compiled, as a part of `target_*.cpp`, but nothing calls it.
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

        # The build signs every return address that is kept on the stack (`-mbranch-protection=pac-ret`), but the flag
        # does nothing for hand-written assembly. The kernels of the light and heavy formats do not touch the link
        # register `x30` at all. The Huffman kernel of the entropy format takes `x30` as one more scratch register and
        # keeps its return address on the stack, without signing it. It is built from a copy of its file with two
        # instructions added: `paciasp` before the address is saved, `autiasp` after it is loaded back. Both are
        # no-ops on cores without pointer authentication.
        #
        # The checks are strict, so that an update of the library cannot lose the change without a notice.
        #
        # With `ENABLE_BTI`, every object must be marked as compatible with BTI, or `-z bti-report` fails the link. The
        # compiler marks the objects it compiles, but not the hand-written assembly, so every kernel file is compiled
        # with the note of `programs/aarch64_branch_protection_note.inc` included. The note is correct only because the
        # kernels have the landing pads: `bti c` at the entry of every function, and `bti j` at every target of the
        # only indirect branch, the jump table of the delta kernel of the entropy format. The checks below make sure
        # that it stays so.
        set (ASM_KERNELS_SRCS "")
        foreach (FORMAT light heavy)
            set (KERNELS_FILE "${SRC_DIR}/decompressor_zoo/${FORMAT}_safe_kernels/aarch64.inc")
            set_property (DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS "${KERNELS_FILE}")
            file (READ "${KERNELS_FILE}" KERNELS)
            if (KERNELS MATCHES "[xw]30")
                message (FATAL_ERROR "misa77: the AArch64 kernels of the ${FORMAT} format use the link register now. "
                    "Check that they do not keep an unsigned return address on the stack")
            endif ()
            if (KERNELS MATCHES "[ \t](br|blr|braa|brab|blraa|blrab)[ \t]")
                message (FATAL_ERROR "misa77: the AArch64 kernels of the ${FORMAT} format have an indirect branch now. "
                    "Check that every target of it starts with `bti j`")
            endif ()
            if (NOT KERNELS MATCHES "\nSYM\\(KERNEL_NAME\\):\n[ \t]+hint[ \t]+#34[ \t]")
                message (FATAL_ERROR "misa77: the AArch64 kernel of the ${FORMAT} format does not start with `bti c`")
            endif ()
            list (APPEND ASM_KERNELS_SRCS "${SRC_DIR}/decompressor_zoo/${FORMAT}_safe_kernels/aarch64_neon.S")
        endforeach ()

        set (ENTROPY_KERNELS_DIR "${SRC_DIR}/decompressor_zoo/entropy_safe_kernels")
        set (SIGNED_KERNELS_DIR "${CMAKE_CURRENT_BINARY_DIR}/entropy_safe_kernels_signed")
        set_property (DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS "${ENTROPY_KERNELS_DIR}/aarch64.inc")
        file (READ "${ENTROPY_KERNELS_DIR}/aarch64.inc" KERNELS)

        string (REGEX MATCHALL "[ \t](br|blr|braa|brab|blraa|blrab)[ \t]" INDIRECT_BRANCHES "${KERNELS}")
        list (LENGTH INDIRECT_BRANCHES INDIRECT_BRANCHES_COUNT)
        if (NOT INDIRECT_BRANCHES_COUNT EQUAL 1 OR NOT KERNELS MATCHES "\nL\\(delta_\\\\s\\):\n[ \t]+hint[ \t]+#36[ \t]")
            message (FATAL_ERROR "misa77: the indirect branches of the AArch64 kernels of the entropy format have changed. "
                "Check that every target of them starts with `bti j`")
        endif ()
        if (NOT KERNELS MATCHES "\\\\name:\n[ \t]+hint[ \t]+#34[ \t]")
            message (FATAL_ERROR "misa77: the AArch64 kernels of the entropy format do not start with `bti c`")
        endif ()

        string (REGEX MATCHALL "st[rp][ \t]+(x[0-9]+,[ \t]*)?x30," LINK_REGISTER_STORES "${KERNELS}")
        list (LENGTH LINK_REGISTER_STORES LINK_REGISTER_STORES_COUNT)
        if (NOT LINK_REGISTER_STORES_COUNT EQUAL 1)
            message (FATAL_ERROR "misa77: the AArch64 kernels of the entropy format save the link register in "
                "${LINK_REGISTER_STORES_COUNT} places instead of one. Sign the return address in every one of them")
        endif ()

        # Replaces the only occurrence of `from` in the kernels.
        function (misa77_replace_once from to)
            string (FIND "${KERNELS}" "${from}" first_position)
            string (FIND "${KERNELS}" "${from}" last_position REVERSE)
            if (first_position EQUAL -1 OR NOT first_position EQUAL last_position)
                message (FATAL_ERROR "misa77: the Huffman kernel for AArch64 has changed, expected to find once:\n${from}")
            endif ()
            string (REPLACE "${from}" "${to}" result "${KERNELS}")
            set (KERNELS "${result}" PARENT_SCOPE)
        endfunction ()

        misa77_replace_once (
            "    FUNC    SYM(KERNEL_HUFFMAN)\n    sub     sp, sp, #96\n"
            "    FUNC    SYM(KERNEL_HUFFMAN)\n    hint    #25                             // paciasp\n    sub     sp, sp, #96\n")
        misa77_replace_once (
            "    ldr     x30, [sp, #80]\n    add     sp, sp, #96\n    ret\n"
            "    ldr     x30, [sp, #80]\n    add     sp, sp, #96\n    hint    #29                             // autiasp\n    ret\n")

        set (PREVIOUS_KERNELS "")
        if (EXISTS "${SIGNED_KERNELS_DIR}/aarch64.inc")
            file (READ "${SIGNED_KERNELS_DIR}/aarch64.inc" PREVIOUS_KERNELS)
        endif ()
        # Rewriting an unchanged file would rebuild the kernels after each run of CMake.
        if (NOT PREVIOUS_KERNELS STREQUAL KERNELS)
            file (WRITE "${SIGNED_KERNELS_DIR}/aarch64.inc" "${KERNELS}")
        endif ()
        # This file includes "aarch64.inc", which is found next to it: the copy with the signed return address.
        configure_file ("${ENTROPY_KERNELS_DIR}/aarch64_neon.S" "${SIGNED_KERNELS_DIR}/aarch64_neon.S" COPYONLY)
        list (APPEND ASM_KERNELS_SRCS "${SIGNED_KERNELS_DIR}/aarch64_neon.S")

        set_source_files_properties (${ASM_KERNELS_SRCS} PROPERTIES
            COMPILE_OPTIONS "-include;${ClickHouse_SOURCE_DIR}/programs/aarch64_branch_protection_note.inc")
        list (APPEND SRCS ${ASM_KERNELS_SRCS})
    endif ()
endif ()

add_library (_misa77 ${SRCS})

target_include_directories (_misa77 PRIVATE "${SRC_DIR}")
target_include_directories (_misa77 SYSTEM PUBLIC "${LIBRARY_DIR}/include")

target_compile_definitions (_misa77 PRIVATE "MISA77_VARIANT=${MISA77_VARIANT}")
# For `dispatch.cpp`, which instantiates the light2 format with the helpers of the instruction set.
target_compile_definitions (_misa77 PRIVATE "MISA77_ISA_LIB_HEADER=\"isa/lib_${MISA77_VARIANT}.h\"")
if (MISA77_ASM_KERNELS)
    target_compile_definitions (_misa77 PRIVATE MISA77_ASM_KERNELS=1)
endif ()

message (STATUS "Using misa77: variant ${MISA77_VARIANT}, assembly kernels ${MISA77_ASM_KERNELS}")

add_library (ch_contrib::misa77 ALIAS _misa77)
