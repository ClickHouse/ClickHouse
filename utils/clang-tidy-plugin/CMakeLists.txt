# A module of clang-tidy checks for the ClickHouse code, loaded with `clang-tidy --load=<module>`.
# It is not a part of the ClickHouse build: it is built by itself, see README.md.
#
# The module must be built against the LLVM release of the clang-tidy binary that loads it:
# pass -DClang_DIR=<prefix of that LLVM>/lib/cmake/clang.

cmake_minimum_required(VERSION 3.20)
project(clickhouse_clang_tidy_plugin CXX)

find_package(Clang REQUIRED CONFIG)
message(STATUS "LLVM ${LLVM_PACKAGE_VERSION} from ${LLVM_DIR}")

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# Nothing is linked: the symbols come from the clang-tidy binary when it loads the module.
add_library(clickhouse_clang_tidy_plugin MODULE AstFieldChecks.cpp MaybeUnusedChecks.cpp)
target_include_directories(clickhouse_clang_tidy_plugin SYSTEM PRIVATE ${LLVM_INCLUDE_DIRS} ${CLANG_INCLUDE_DIRS})
# `LLVM_DEFINITIONS` is one string of `-D` options.
separate_arguments(LLVM_DEFINITIONS_LIST NATIVE_COMMAND ${LLVM_DEFINITIONS})
target_compile_definitions(clickhouse_clang_tidy_plugin PRIVATE ${LLVM_DEFINITIONS_LIST})
target_compile_options(clickhouse_clang_tidy_plugin PRIVATE -Wall -Wextra -fno-exceptions)
if (NOT LLVM_ENABLE_RTTI)
    target_compile_options(clickhouse_clang_tidy_plugin PRIVATE -fno-rtti)
endif ()
