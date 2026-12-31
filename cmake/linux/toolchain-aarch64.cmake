# Toolchain for aarch64 Linux. The default is a fully static binary against musl libc built
# from sources (see contrib/musl-cmake); USE_MUSL=OFF selects the glibc sysroot instead.
# See linux/toolchain-x86_64.cmake for details about multiple load of toolchain file.
include_guard(GLOBAL)

# libc selection. `ENABLE_GPU` flips the default to glibc: the experimental GPU engine
# cannot be linked statically (see cmake/cuda.cmake), and a second flag for the same
# decision would only be something to forget. An explicit -DUSE_MUSL=ON together with
# -DENABLE_GPU=1 is rejected in cmake/cuda.cmake. Either flag changes the compiler
# target, so switching needs a fresh build directory.
if (ENABLE_GPU)
    set (USE_MUSL_DEFAULT OFF)
else ()
    set (USE_MUSL_DEFAULT ON)
endif ()
option (USE_MUSL "Link statically against the bundled musl libc (OFF: the glibc sysroot)" ${USE_MUSL_DEFAULT})
# try_compile projects load this file again without the parent's cache; hand the
# decision over so that a probe is built for the same libc as the main build.
list (APPEND CMAKE_TRY_COMPILE_PLATFORM_VARIABLES ENABLE_GPU USE_MUSL)

set (CMAKE_TRY_COMPILE_TARGET_TYPE STATIC_LIBRARY)

set (CMAKE_SYSTEM_NAME "Linux")
set (CMAKE_SYSTEM_PROCESSOR "aarch64")

set (TOOLCHAIN_PATH "${CMAKE_CURRENT_LIST_DIR}/../../contrib/sysroot/linux-aarch64")

set (CMAKE_SYSROOT "${TOOLCHAIN_PATH}/aarch64-linux-gnu/libc")

# Make sure to ignore global clang configuration files which could influence the
# build environment using --no-default-config
set (CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} --no-default-config")
set (CMAKE_MODULE_LINKER_FLAGS "${CMAKE_MODULE_LINKER_FLAGS} --no-default-config")

if (USE_MUSL)
    set (CMAKE_C_COMPILER_TARGET "aarch64-linux-musl")
    set (CMAKE_CXX_COMPILER_TARGET "aarch64-linux-musl")
    set (CMAKE_ASM_COMPILER_TARGET "aarch64-linux-musl")

    # The glibc sysroot is used only for kernel headers (linux/, asm/, asm-generic/);
    # musl's own headers are given higher priority via the -isystem flags below.
    #
    # -nostdlibinc drops the sysroot's glibc userspace headers from the default search
    # path; musl's headers are passed explicitly instead, and the kernel (uapi) headers
    # are whitelisted through the kernel-headers symlink directory created in
    # cmake/musl.cmake. Target-specific include directories precede these flags on the
    # compile command line, so they do not disturb the include order while building
    # musl itself.
    set (MUSL_SOURCE_PATH "${CMAKE_CURRENT_LIST_DIR}/../../contrib/musl")
    set (MUSL_STUB_INCLUDE_PATH "${CMAKE_CURRENT_LIST_DIR}/../../contrib/musl-cmake/include")
    # Two of these directories are in the build directory: the generated musl headers
    # (contrib/musl-cmake) and the kernel-headers symlinks (cmake/musl.cmake). They are
    # filled later in the configure, but they must exist already when CMake detects the
    # compiler: clang omits a missing directory from its include search list, and then
    # CMake does not count it in CMAKE_<LANG>_IMPLICIT_INCLUDE_DIRECTORIES. The `musl`
    # target exports the generated directory as an include directory, so it would be
    # passed a second time to every compilation. The command line would differ from a
    # build directory that was configured again later, and ccache would not share hits
    # between them. The detection result is cached in CMakeFiles, so the extra flag
    # stays until that directory is removed. The try_compile projects get the flags of
    # the main project, so they do not need the directories in their own binary dir.
    if (NOT CMAKE_IN_TRY_COMPILE)
        file (MAKE_DIRECTORY "${CMAKE_BINARY_DIR}/contrib/musl-cmake/include" "${CMAKE_BINARY_DIR}/contrib/musl-cmake/kernel-headers")
    endif ()
    set (MUSL_INCLUDE_FLAGS "-nostdlibinc -isystem ${MUSL_STUB_INCLUDE_PATH} -isystem ${CMAKE_BINARY_DIR}/contrib/musl-cmake/include -isystem ${MUSL_SOURCE_PATH}/include -isystem ${MUSL_SOURCE_PATH}/arch/aarch64 -isystem ${MUSL_SOURCE_PATH}/arch/generic -isystem ${CMAKE_BINARY_DIR}/contrib/musl-cmake/kernel-headers")

    set (CMAKE_C_FLAGS "${CMAKE_C_FLAGS} ${MUSL_INCLUDE_FLAGS} --no-default-config")
    set (CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} ${MUSL_INCLUDE_FLAGS} --no-default-config")
    set (CMAKE_ASM_FLAGS "${CMAKE_ASM_FLAGS} ${MUSL_INCLUDE_FLAGS} --no-default-config")

    # musl's name for the target architecture: the arch/<MUSL_ARCH> directory in the musl sources.
    set (MUSL_ARCH "aarch64")
    add_definitions(-DUSE_MUSL=1 -D__MUSL__=1)

    # On aarch64, the kernel UAPI headers pulled in via <asm/ptrace.h> (asm/sigcontext.h,
    # linux/prctl.h) and via <linux/sysctl.h> (linux/sysinfo.h) redefine structs that musl's own
    # headers (bits/signal.h, sys/prctl.h, sys/sysinfo.h) already provide with identical layout -
    # whichever of the two is included second in a given translation unit fails to compile. This
    # does not happen on x86_64: its asm/ptrace.h does not pull in asm/sigcontext.h at all. Rather
    # than patching every affected source file (ClickHouse's own, or any contrib, present or
    # future) as it is discovered, block the kernel copy everywhere via its own include guards;
    # musl's copy, which every such translation unit needs anyway on this toolchain, then wins
    # regardless of include order.
    add_definitions(-D__ASM_SIGCONTEXT_H -D_LINUX_PRCTL_H -D_LINUX_SYSINFO_H)
else ()
    set (CMAKE_C_COMPILER_TARGET "aarch64-linux-gnu")
    set (CMAKE_CXX_COMPILER_TARGET "aarch64-linux-gnu")
    set (CMAKE_ASM_COMPILER_TARGET "aarch64-linux-gnu")

    set (CMAKE_C_FLAGS "${CMAKE_C_FLAGS} --gcc-toolchain=${TOOLCHAIN_PATH} --no-default-config")
    set (CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} --gcc-toolchain=${TOOLCHAIN_PATH} --no-default-config")
    set (CMAKE_ASM_FLAGS "${CMAKE_ASM_FLAGS} --gcc-toolchain=${TOOLCHAIN_PATH} --no-default-config")
endif ()
