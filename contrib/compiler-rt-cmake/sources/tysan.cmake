# Source: contrib/llvm-project/compiler-rt/lib/tysan/CMakeLists.txt
#   - TYSAN_SOURCES        ← upstream TYSAN_SOURCES
#
# No arch-specific files in TySan.

set(TYSAN_SOURCES
    tysan.cpp
    tysan_interceptors.cpp
)
