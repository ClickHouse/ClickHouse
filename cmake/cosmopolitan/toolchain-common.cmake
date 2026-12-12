# Common part of the toolchain files for Cosmopolitan Libc (https://github.com/jart/cosmopolitan).
#
# This target exists for fun and is not in CI, so expect it to be broken.
#
# A program linked with Cosmopolitan Libc is an "Actually Portable Executable": one file that
# runs on Linux, macOS, Windows, FreeBSD, OpenBSD and NetBSD. The libc is not built from sources
# here: it comes prebuilt, with its headers, linker scripts and tools, in the `cosmocc` toolchain,
# which has to be downloaded and unpacked separately:
#
#   https://github.com/jart/cosmopolitan/releases
#
#   cmake -DCMAKE_TOOLCHAIN_FILE=cmake/cosmopolitan/toolchain-aarch64.cmake -DCOSMOCC=/path/to/cosmocc ...
#
# Only the libc, the linker and a few post-processing tools are taken from `cosmocc`. The compiler
# is the usual Clang, and libc++, libc++abi and libunwind are built from `contrib`, as everywhere.
#
# The including file sets `COSMO_ARCH` (`aarch64` or `x86_64`) before including this one.

set (CMAKE_SYSTEM_NAME "Cosmopolitan")
set (CMAKE_SYSTEM_PROCESSOR "${COSMO_ARCH}")
list (APPEND CMAKE_MODULE_PATH "${CMAKE_CURRENT_LIST_DIR}")

set (CMAKE_TRY_COMPILE_TARGET_TYPE STATIC_LIBRARY)

set (COSMOCC "" CACHE PATH "Path to the unpacked cosmocc toolchain (https://github.com/jart/cosmopolitan/releases)")
# try_compile projects load this file again without the parent's cache.
list (APPEND CMAKE_TRY_COMPILE_PLATFORM_VARIABLES COSMOCC)
if (NOT EXISTS "${COSMOCC}/include/libc/integral/normalize.inc")
    message (FATAL_ERROR "Set COSMOCC to the directory of the unpacked cosmocc toolchain, see https://github.com/jart/cosmopolitan/releases")
endif ()

set (COSMO_INCLUDE_DIR "${COSMOCC}/include")
set (COSMO_LIBRARY_DIR "${COSMOCC}/${COSMO_ARCH}-linux-cosmo/lib")
set (COSMO_BIN_DIR "${COSMOCC}/bin")

# The compiler targets Linux with musl: Cosmopolitan uses the System V ABI of Linux on every
# operating system, and its own compiler is a GCC for `<arch>-linux-cosmo`. Clang does not know
# that environment; musl is the closest one it does know (static linking, no glibc-only functions
# assumed to exist).
set (CMAKE_C_COMPILER_TARGET "${COSMO_ARCH}-unknown-linux-musl")
set (CMAKE_CXX_COMPILER_TARGET "${COSMO_ARCH}-unknown-linux-musl")
set (CMAKE_ASM_COMPILER_TARGET "${COSMO_ARCH}-unknown-linux-musl")

# The same flags as the `cosmocc` compiler wrapper passes (see `bin/cosmocross` in the toolchain):
#
# -nostdinc with the headers of the toolchain: they include the compiler's own headers
#   (`stddef.h`, intrinsics) in variants for GCC and for Clang.
# -include libc/integral/normalize.inc: the prelude that every header of Cosmopolitan relies on.
#   It also undefines `__linux__`: the program does not know at compile time where it will run.
# -include prelude.h: what Clang needs on top of that prelude, see the file.
# -fno-pie: an Actually Portable Executable is loaded at a fixed address.
# -fno-omit-frame-pointer: the libc walks the frame pointers for its backtraces.
set (COSMO_FLAGS "--no-default-config -nostdinc -isystem ${COSMO_INCLUDE_DIR} -include libc/integral/normalize.inc -include ${CMAKE_CURRENT_LIST_DIR}/prelude.h -D__COSMOPOLITAN__ -D__COSMOCC__ -fno-pie -fno-omit-frame-pointer -fno-semantic-interposition")

if (COSMO_ARCH STREQUAL "aarch64")
    # x28 holds the thread pointer, because `tpidr_el0` is not available to programs on macOS, and
    # x18 is reserved by macOS and Windows. `fixupobj` rewrites every `mrs xN, tpidr_el0` of the
    # linked executable to `mov xN, x28`, see programs/CMakeLists.txt.
    # `char` is signed on every architecture in the Cosmopolitan ABI.
    set (COSMO_FLAGS "${COSMO_FLAGS} -ffixed-x18 -ffixed-x28 -fsigned-char")
    set (COSMO_LINKER_SCRIPT "${COSMO_LIBRARY_DIR}/aarch64.lds")
    set (COSMO_PAGE_SIZE 16384)
    set (COSMO_CRT "${COSMO_LIBRARY_DIR}/crt.o")
elseif (COSMO_ARCH STREQUAL "x86_64")
    # -mno-red-zone: signal handlers and the Windows parts of the libc run on the stack of the
    #   interrupted code.
    # -mno-tls-direct-seg-refs: thread-local variables are reached through `%fs:0`, and `tlscc`
    #   (the compiler launcher set below) rewrites exactly these loads to calls into the libc,
    #   because the `%fs` register does not hold the thread pointer on Windows and macOS.
    set (COSMO_FLAGS "${COSMO_FLAGS} -mno-red-zone -mno-tls-direct-seg-refs")
    set (COSMO_LINKER_SCRIPT "${COSMO_LIBRARY_DIR}/ape.lds")
    set (COSMO_PAGE_SIZE 4096)
    set (COSMO_CRT "${COSMO_LIBRARY_DIR}/ape-no-modify-self.o ${COSMO_LIBRARY_DIR}/crt.o")
else ()
    message (FATAL_ERROR "Cosmopolitan Libc supports only x86_64 and aarch64")
endif ()

set (CMAKE_C_FLAGS "${CMAKE_C_FLAGS} ${COSMO_FLAGS}")
set (CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} ${COSMO_FLAGS}")
set (CMAKE_ASM_FLAGS "${CMAKE_ASM_FLAGS} ${COSMO_FLAGS}")

# The linker is the GNU ld of the toolchain, not LLD: the linker scripts of Cosmopolitan Libc are
# written for it. An x86_64 executable linked by LLD does not start (the script lays out the MZ and
# PE headers along with the ELF ones). An aarch64 one does run on Linux, but LLD makes its read-only
# and writable segments share a page, and `apelink` refuses such an executable.
#
# The tools of the toolchain are Actually Portable Executables themselves, which the kernel runs
# only through a shell (or with `binfmt_misc` set up), hence the wrapper.
file (WRITE "${CMAKE_BINARY_DIR}/cosmo-ld" "#!/bin/sh\nexec /bin/sh \"${COSMO_BIN_DIR}/${COSMO_ARCH}-linux-cosmo-ld.bfd\" \"$@\"\n")
file (CHMOD "${CMAKE_BINARY_DIR}/cosmo-ld" PERMISSIONS OWNER_READ OWNER_WRITE OWNER_EXECUTE GROUP_READ GROUP_EXECUTE WORLD_READ WORLD_EXECUTE)
set (LINKER_NAME "${CMAKE_BINARY_DIR}/cosmo-ld" CACHE FILEPATH "" FORCE)

if (COSMO_ARCH STREQUAL "x86_64")
    # `tlscc` compiles a C or C++ source to assembly, replaces every load of the thread pointer
    # (`movq %fs:0, %reg`, `addq %fs:0, %reg`) with a call into the libc, and assembles the result.
    # Other commands (assembly sources, preprocessing) pass through it unchanged.
    file (WRITE "${CMAKE_BINARY_DIR}/cosmo-tlscc" "#!/bin/sh\nexec /bin/sh \"${COSMO_BIN_DIR}/tlscc\" \"$@\"\n")
    file (CHMOD "${CMAKE_BINARY_DIR}/cosmo-tlscc" PERMISSIONS OWNER_READ OWNER_WRITE OWNER_EXECUTE GROUP_READ GROUP_EXECUTE WORLD_READ WORLD_EXECUTE)
    set (CMAKE_C_COMPILER_LAUNCHER "${CMAKE_BINARY_DIR}/cosmo-tlscc" ${CMAKE_C_COMPILER_LAUNCHER})
    set (CMAKE_CXX_COMPILER_LAUNCHER "${CMAKE_BINARY_DIR}/cosmo-tlscc" ${CMAKE_CXX_COMPILER_LAUNCHER})
endif ()

foreach (kind EXE MODULE)
    set (CMAKE_${kind}_LINKER_FLAGS "${CMAKE_${kind}_LINKER_FLAGS} --no-default-config")
endforeach ()
