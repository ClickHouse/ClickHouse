# Set standard, system and compiler libraries explicitly for Cosmopolitan Libc.
# See cmake/cosmopolitan/toolchain-common.cmake.

# -nostdlib: neither the default libraries nor the startup objects that the compiler driver would
# take from a sysroot.
set (DEFAULT_LIBS "-nostdlib")

# The libc is one prebuilt archive from the `cosmocc` toolchain. It contains libm, pthreads and the
# compiler builtins (compiler-rt) as well, so there is no contrib/compiler-rt-cmake here.
set (COSMO_LIBC "${COSMO_LIBRARY_DIR}/libcosmo.a")
set (DEFAULT_LIBS "${DEFAULT_LIBS} ${COSMO_LIBC}")

message(STATUS "Default libraries: ${DEFAULT_LIBS}")

set(CMAKE_CXX_STANDARD_LIBRARIES ${DEFAULT_LIBS})
set(CMAKE_C_STANDARD_LIBRARIES ${DEFAULT_LIBS})

# The same link flags as the `cosmocc` compiler wrapper passes (see `bin/cosmocross` in the
# toolchain): a static executable at a fixed address, laid out by the linker script of
# Cosmopolitan, with its startup object first on the link line.
# -z norelro: the loader of Actually Portable Executables does not apply it.
set (COSMO_LINKER_SCRIPT_FLAGS "-Wl,-T,${COSMO_LINKER_SCRIPT}")
if (COSMO_ARCH STREQUAL "x86_64")
    # The index of the unwind tables in an output section of its own, see the comment in the file.
    # The file goes before the linker script of the libc, because its `INSERT` moves every statement
    # that precedes it. The two symbols that libunwind takes the index by go after the linker
    # script, because it assigns them as well, and the last assignment wins.
    set (COSMO_LINKER_SCRIPT_FLAGS "-Wl,-T,${CMAKE_CURRENT_LIST_DIR}/x86_64-eh-frame-hdr.lds ${COSMO_LINKER_SCRIPT_FLAGS}")
    set (COSMO_LINKER_SCRIPT_FLAGS "${COSMO_LINKER_SCRIPT_FLAGS} -Wl,--defsym=__eh_frame_hdr_start=__clickhouse_eh_frame_hdr_start")
    set (COSMO_LINKER_SCRIPT_FLAGS "${COSMO_LINKER_SCRIPT_FLAGS} -Wl,--defsym=__eh_frame_hdr_end=__clickhouse_eh_frame_hdr_end")
endif ()

set (CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} ${COSMO_CRT} -static -no-pie ${COSMO_LINKER_SCRIPT_FLAGS}")
set (CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -Wl,-z,common-page-size=${COSMO_PAGE_SIZE} -Wl,-z,max-page-size=16384")
set (CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -Wl,-z,norelro -Wl,-z,noexecstack -Wl,--gc-sections")

# GNU ld resolves the members of an archive only against what precedes it on the command line, and
# the libraries here depend on each other in cycles, so they are linked as one group. The group
# starts before the objects, because with a response file CMake puts the libraries in place of
# `<OBJECTS>`, and nothing in place of `<LINK_LIBRARIES>`.
set (CMAKE_C_LINK_EXECUTABLE "<CMAKE_C_COMPILER> <FLAGS> <CMAKE_C_LINK_FLAGS> <LINK_FLAGS> -Wl,--start-group <OBJECTS> -o <TARGET> <LINK_LIBRARIES> -Wl,--end-group")
set (CMAKE_CXX_LINK_EXECUTABLE "<CMAKE_CXX_COMPILER> <FLAGS> <CMAKE_CXX_LINK_FLAGS> <LINK_FLAGS> -Wl,--start-group <OBJECTS> -o <TARGET> <LINK_LIBRARIES> -Wl,--end-group")

# pthreads are in the libc.
add_library(Threads::Threads INTERFACE IMPORTED)

include (cmake/unwind.cmake)
include (cmake/cxx.cmake)
