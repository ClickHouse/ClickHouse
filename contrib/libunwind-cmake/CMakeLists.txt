set(LIBUNWIND_SOURCE_DIR "${ClickHouse_SOURCE_DIR}/contrib/llvm-project/libunwind")

set(LIBUNWIND_CXX_SOURCES
    "${LIBUNWIND_SOURCE_DIR}/src/libunwind.cpp"
    "${LIBUNWIND_SOURCE_DIR}/src/Unwind-EHABI.cpp"
    "${LIBUNWIND_SOURCE_DIR}/src/Unwind-seh.cpp")

set(LIBUNWIND_C_SOURCES
    "${LIBUNWIND_SOURCE_DIR}/src/UnwindLevel1.c"
    "${LIBUNWIND_SOURCE_DIR}/src/UnwindLevel1-gcc-ext.c"
    "${LIBUNWIND_SOURCE_DIR}/src/Unwind-sjlj.c"
    # Use unw_backtrace to override libgcc's backtrace symbol for better ABI compatibility
    unwind-override.c)
set_source_files_properties(${LIBUNWIND_C_SOURCES} PROPERTIES COMPILE_FLAGS "-std=c99")

set(LIBUNWIND_ASM_SOURCES
    "${LIBUNWIND_SOURCE_DIR}/src/UnwindRegistersRestore.S"
    "${LIBUNWIND_SOURCE_DIR}/src/UnwindRegistersSave.S")

enable_language(ASM)

set(LIBUNWIND_SOURCES
    ${LIBUNWIND_CXX_SOURCES}
    ${LIBUNWIND_C_SOURCES}
    ${LIBUNWIND_ASM_SOURCES})

add_library(unwind ${LIBUNWIND_SOURCES})
set_target_properties(unwind PROPERTIES FOLDER "contrib/libunwind-cmake")

target_include_directories(unwind SYSTEM BEFORE PUBLIC $<BUILD_INTERFACE:${LIBUNWIND_SOURCE_DIR}/include>)
target_compile_definitions(unwind PRIVATE -D_LIBUNWIND_NO_HEAP=1)
target_compile_definitions(unwind PRIVATE -D_LIBUNWIND_REMEMBER_STACK_ALLOC=1)
# NOTE: from this macros sizeof(unw_context_t)/sizeof(unw_cursor_t) is depends, so it should be set always
target_compile_definitions(unwind PUBLIC -D_LIBUNWIND_IS_NATIVE_ONLY)

# We should enable optimizations (otherwise it will be too slow in debug)
# and disable sanitizers (otherwise infinite loop may happen)
target_compile_options(unwind PRIVATE -O3 -fno-exceptions -funwind-tables -fno-sanitize=all $<$<COMPILE_LANGUAGE:CXX>:-nostdinc++ -fno-rtti>)
# CFI does not interfere with unwinding. Without it, the callbacks that libunwind passes through checked indirect calls,
# such as `findUnwindSectionsByPhdr` to `dl_iterate_phdr`, carry no CFI type and fail the check.
if (ENABLE_CFI)
    target_compile_options(unwind PRIVATE $<$<COMPILE_LANGUAGE:C,CXX>:-fsanitize=cfi>)
endif ()

target_compile_options(unwind PRIVATE -Wno-unused-but-set-variable)

if (OS_WINDOWS)
    # On x86_64 Windows the unwinder is driven by SEH (`Unwind-seh.cpp`), which uses
    # `NTSTATUS`. The MSVC SDK declares that type in `winnt.h`, but mingw-w64 keeps it in
    # `ntdef.h`, which `windows.h` does not pull in, so force-include it. Done here rather
    # than by patching the LLVM submodule so that libunwind stays at upstream.
    set_source_files_properties("${LIBUNWIND_SOURCE_DIR}/src/Unwind-seh.cpp"
        PROPERTIES COMPILE_FLAGS "-include ntdef.h")
endif ()

# The library is using register variables that are bound to specific registers
# Example: DwarfInstructions.hpp: register unsigned long long x16 __asm("x16") = cfa;
target_compile_options(unwind PRIVATE "$<$<COMPILE_LANGUAGE:CXX>:-Wno-register>")

if (OS_COSMOPOLITAN)
    # Find the unwind tables by the symbols that the linker script of Cosmopolitan Libc defines
    # (`__eh_frame_hdr_start` and others) instead of by `dl_iterate_phdr`: an Actually Portable
    # Executable has no ELF program headers in memory on most operating systems. The libunwind of
    # Cosmopolitan itself is built the same way.
    target_compile_definitions(unwind PRIVATE -D_LIBUNWIND_IS_BAREMETAL=1)
endif ()

if (USE_MUSL)
    add_dependencies(unwind musl-headers)
    # The arch dirs are not in the toolchain flags to avoid include order issues in musl's own build.
    target_include_directories(unwind SYSTEM BEFORE PRIVATE
        "${ClickHouse_SOURCE_DIR}/contrib/musl/arch/${MUSL_ARCH}"
        "${ClickHouse_SOURCE_DIR}/contrib/musl/arch/generic"
    )
endif()
