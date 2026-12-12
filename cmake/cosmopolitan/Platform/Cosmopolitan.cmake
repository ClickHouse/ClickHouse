# CMake platform definition for Cosmopolitan Libc (https://github.com/jart/cosmopolitan).
#
# CMake looks for `Platform/${CMAKE_SYSTEM_NAME}.cmake` in `CMAKE_MODULE_PATH`, and the toolchain
# files in this directory put it there. Without this file CMake asks to "create Platform/Cosmopolitan".
#
# Cosmopolitan presents a POSIX environment, so tell that to the `find_*` commands and to the
# `if (UNIX)` checks of third-party CMake code.
set (UNIX 1)

# Executables are linked statically, at a fixed address, by a linker script: there are no shared
# libraries and no `dlopen` of anything built here.
set_property (GLOBAL PROPERTY TARGET_SUPPORTS_SHARED_LIBS FALSE)
set (CMAKE_DL_LIBS "")
