# Toolchain for aarch64 with Cosmopolitan Libc, see toolchain-common.cmake.
# See linux/toolchain-x86_64.cmake for details about multiple load of toolchain file.
include_guard(GLOBAL)

set (COSMO_ARCH "aarch64")
include ("${CMAKE_CURRENT_LIST_DIR}/toolchain-common.cmake")
