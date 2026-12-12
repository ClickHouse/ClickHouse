# Set standard, system and compiler libraries explicitly.
# This is intended for more control of what we are linking.

set (DEFAULT_LIBS "-nodefaultlibs")

# Wire compiler-rt runtimes (builtins/sanitizers/XRay) into the link flags.
include (cmake/compiler_rt_link.cmake)

if (ENABLE_PG83_STR)
    set (STR_LIBRARY "${CMAKE_BINARY_DIR}/contrib/str-cmake/libstr.a")
    target_link_libraries (global-libs INTERFACE ch_contrib::str)
    # Load the definitions before other archives, including LLVM libc and Rust runtimes.
    set (CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -Wl,--whole-archive ${STR_LIBRARY} -Wl,--no-whole-archive")
endif ()

# `libllvmlibc` supplies both the math functions and the SIMD memory functions
# (`memcpy`/`memmove`/`memset`/`memcmp`/`bcmp`/`memmem`). Disabling it on
# x86_64/aarch64 reverts all of them to the system libc, including `memcpy` —
# which then carries a versioned glibc symbol again (no portability shim).
# On s390x it supplies only the math functions; the memory functions are always
# taken from the system libc there (see contrib/libllvmlibc-cmake).
option (ENABLE_LLVM_LIBC_MATH "Use math and memory functions from llvm-libc instead of glibc" ON)
if (NOT (ARCH_AMD64 OR ARCH_AARCH64 OR ARCH_S390X))
    set(ENABLE_LLVM_LIBC_MATH OFF)
endif()

if (ENABLE_LLVM_LIBC_MATH)
    # Named by path: a `link_directories` entry would also end up in the RUNPATH of every binary.
    set (LLVM_LIBC_LIBRARY "${CMAKE_BINARY_DIR}/contrib/libllvmlibc-cmake/liblibllvmlibc.a")
    target_link_libraries(global-libs INTERFACE libllvmlibc)
    set (DEFAULT_LIBS "${DEFAULT_LIBS} ${LLVM_LIBC_LIBRARY}")

    if (ARCH_AARCH64 AND NOT SANITIZE)
        # AdvSIMD/MTE string routines from ARM's optimized-routines
        # (see contrib/optimized-routines-cmake). Not linked under sanitizers at all:
        # the definitions are strong, so the interceptors would otherwise only stay
        # in effect for as long as every routine here is intercepted and the
        # sanitizer runtimes stay ahead of `aor` on the link line.
        set (AOR_LIBRARY "${CMAKE_BINARY_DIR}/contrib/optimized-routines-cmake/libaor.a")
        target_link_libraries(global-libs INTERFACE aor)
        set (DEFAULT_LIBS "${DEFAULT_LIBS} ${AOR_LIBRARY}")
    endif()

    if (NOT SANITIZE)
        # Force every llvm-libc member into the link ahead of all objects and archives
        # (linker flags precede them on the link line).
        # Symbol resolution in archives is first-definition-wins in command-line order, and
        # the Rust static libraries precede libllvmlibc there, so without this the libm
        # functions Rust's compiler_builtins exports (cbrt, fmod, fma - baseline-CPU builds)
        # would shadow the llvm-libc ones whenever symbol localization is bypassed. With all
        # members pre-loaded, later archives can never supply an already-defined symbol, so
        # this also covers the mem functions without per-symbol -u flags.
        #
        # Skipped under sanitizers, where the interceptors must wrap the libc mem functions
        # instead (same reason the -u forcing was skipped before).
        set (CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -Wl,--whole-archive ${LLVM_LIBC_LIBRARY} -Wl,--no-whole-archive")
        if (ARCH_AARCH64)
            set (CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -Wl,--whole-archive ${AOR_LIBRARY} -Wl,--no-whole-archive")
        endif()
        # Redundant with --whole-archive above, but kept as a backstop for the mem functions
        # in case the whole-archive link is ever weakened or repositioned.
        set (CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -Wl,-u,memcpy -Wl,-u,memmove -Wl,-u,memset -Wl,-u,memcmp")
    endif()
endif()

if (OS_ANDROID)
    # pthread and rt are included in libc
    set (DEFAULT_LIBS "${DEFAULT_LIBS} -lc -lm -ldl")
elseif (USE_MUSL)
    # musl itself is linked in cmake/musl.cmake. -nostartfiles: don't use glibc's crt*.o
    # from the sysroot; musl's own startup files (copied to stable paths in
    # contrib/musl-cmake) are wired here in the canonical order: rcrt1.o and crti.o go
    # through CMAKE_EXE_LINKER_FLAGS, which the link line places before all object
    # files, and crtn.o goes at the end of DEFAULT_LIBS, after all libraries — crti and
    # crtn provide the prologue/epilogue of the `.init`/`.fini` sections and must wrap
    # every other contribution to them.
    set (MUSL_CRT_DIR "${CMAKE_BINARY_DIR}/contrib/musl-cmake")
    # -static-pie: a static executable that relocates itself at startup (rcrt1.o), so it keeps ASLR.
    set (CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} ${MUSL_CRT_DIR}/rcrt1.o ${MUSL_CRT_DIR}/crti.o")
    set (DEFAULT_LIBS "${DEFAULT_LIBS} -static-pie -nostartfiles ${MUSL_CRT_DIR}/crtn.o")
    # Every pointer in the binary's data still has to be patched at startup, but packed relative relocations
    # (DT_RELR, applied by musl's ldso/dlstart.c) describe them in ~250 KB instead of ~34 MB of `.rela.dyn`:
    # the binary is that much smaller, and a start with a cold page cache reads that much less.
    set (CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -Wl,-z,pack-relative-relocs")
else ()
    set (DEFAULT_LIBS "${DEFAULT_LIBS} -lc -lm -lrt -lpthread -ldl")
    if (USE_BTI)
        # The startup objects of the sysroot lack the BTI property, see base/glibc-compatibility/crt/aarch64/crt1.c.
        set (CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -nostartfiles ${CMAKE_BINARY_DIR}/base/glibc-compatibility/crt1.o")
    endif ()
endif ()

# The GPU island is built against the system libstdc++, so a binary carrying it needs that library.
# It must stay last: both runtimes define `__gxx_personality_v0`, the linker binds the first on the
# command line, and libstdc++'s does not recognize a libc++ exception - earlier, and the server dies
# on the first `throw` anywhere.
if (ENABLE_GPU)
    set (DEFAULT_LIBS "${DEFAULT_LIBS} ${GPU_LIBSTDCXX_LIBRARY}")
endif ()

message(STATUS "Default libraries: ${DEFAULT_LIBS}")

set(CMAKE_CXX_STANDARD_LIBRARIES ${DEFAULT_LIBS})
set(CMAKE_C_STANDARD_LIBRARIES ${DEFAULT_LIBS})

add_library(Threads::Threads INTERFACE IMPORTED)
if (USE_MUSL)
    # Sanitizer builds link the copy of musl with the intercepted functions
    # renamed to __real_* (see contrib/compiler-rt-cmake). Standalone UBSan
    # (also linked by ENABLE_CFI_DIAGNOSTICS) links the plain musl instead: it
    # intercepts only sigaction and signal, and the renamed copy cannot be made
    # from the LTO bitcode musl is compiled to with ENABLE_CFI. Any future
    # sanitizer mode intentionally falls into the musl_intercepted branch: if
    # compiler-rt does not build the archive for it, the configure fails loudly
    # instead of silently linking a libc whose functions the runtime expects to
    # intercept.
    if (SANITIZE AND NOT SANITIZE STREQUAL "undefined")
        set (MUSL_LIBC_TARGET musl_intercepted)
    else ()
        set (MUSL_LIBC_TARGET musl)
    endif ()
    if (SANITIZE STREQUAL "undefined" OR ENABLE_CFI_DIAGNOSTICS)
        # Bind the UBSan runtime's REAL(sigaction) and REAL(signal) to musl's own definitions. `bsd_signal`, not
        # `signal`: the runtime defines a weak `signal` itself, which a reference to `signal` would bind to.
        set (CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -Wl,--defsym=__real_sigaction=__sigaction -Wl,--defsym=__real_signal=bsd_signal")
    endif ()
    # musl provides pthread in libc.
    set_target_properties(Threads::Threads PROPERTIES INTERFACE_LINK_LIBRARIES ${MUSL_LIBC_TARGET})
else ()
    set_target_properties(Threads::Threads PROPERTIES INTERFACE_LINK_LIBRARIES pthread)
endif ()

include (cmake/unwind.cmake)
include (cmake/cxx.cmake)

if (USE_MUSL)
    include (cmake/musl.cmake)
endif()

if (NOT OS_ANDROID)
    if (NOT USE_MUSL)
        disable_dummy_launchers_if_needed()
        # Our compatibility layer doesn't build under Android, many errors in musl.
        add_subdirectory(base/glibc-compatibility)
        enable_dummy_launchers_if_needed()
    endif ()
    # Built for real in a clang-tidy build too: the code generators that it links (protoc, flatc,
    # grpc_cpp_plugin) reference the traps through libc++.
    disable_dummy_launchers_if_needed()
    add_subdirectory(base/harmful)
    enable_dummy_launchers_if_needed()
    if (USE_MUSL)
        # Our musl does not have the functions that base/harmful traps, so the traps are their only
        # definitions and every executable gets them. All of them are loaded ahead of the objects and
        # archives (linker flags precede them on the link line) instead of on demand: a sanitizer
        # runtime defines the names it intercepts as weak symbols, and the linker does not load an
        # archive member to replace a weak definition, so a call would reach the interceptor and its
        # null REAL() pointer instead of the trap.
        set (HARMFUL_LIBRARY "${CMAKE_BINARY_DIR}/base/harmful/libharmful.a")
        target_link_libraries(global-libs INTERFACE harmful)
        set (CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -Wl,--whole-archive ${HARMFUL_LIBRARY} -Wl,--no-whole-archive")
    endif ()
endif ()
