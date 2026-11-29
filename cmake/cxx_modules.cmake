# Opt-in build with C++20 named modules: `std` and `std.compat` of libc++, and `clickhouse`, which exports
# the declarations of ClickHouse headers and of headers of other libraries (see cmake/cxx_modules/README.md).
#
# Sources of `src`, `programs` and `utils` import `clickhouse` (`-include prelude.h`), and their first include
# directory has stubs of the headers of the module with their macros, so `#include <...>` of them costs nothing.
# The sources do not change, and the build without this option does not change either.

option (ENABLE_CXX_MODULES "Build with C++20 named modules (experimental)" OFF)

if (NOT ENABLE_CXX_MODULES)
    return ()
endif ()

if (NOT CMAKE_CXX_COMPILER_ID STREQUAL "Clang")
    message (FATAL_ERROR "ENABLE_CXX_MODULES requires Clang")
endif ()
# A compiler cache must include the contents of the modules (`-fmodule-file=`) in the cache key of the importers.
# sccache does it (since mozilla/sccache#2516; older versions do not cache such compilations), and so does ccache 4.14
# (also in the depend mode of cmake/ccache.cmake). The custom commands that build the modules are not cached.
# Other launchers (like chcache) are not checked.
if (RULE_LAUNCH_COMPILE)
    message (FATAL_ERROR "ENABLE_CXX_MODULES cannot be used with RULE_LAUNCH_COMPILE")
endif ()
foreach (_cxx_modules_launcher_arg IN LISTS CMAKE_CXX_COMPILER_LAUNCHER CMAKE_C_COMPILER_LAUNCHER)
    # cmake/ccache.cmake runs ccache as `env CCACHE_DEPEND=true ccache` or `env -u SOURCE_DATE_EPOCH ...`.
    if (_cxx_modules_launcher_arg MATCHES "^(env|-u|[A-Za-z_][A-Za-z_0-9]*(=.*)?)$")
        continue ()
    endif ()
    get_filename_component (_cxx_modules_launcher_name "${_cxx_modules_launcher_arg}" NAME)
    if (_cxx_modules_launcher_name STREQUAL "ccache")
        execute_process (COMMAND "${_cxx_modules_launcher_arg}" --version OUTPUT_VARIABLE _cxx_modules_ccache_version COMMAND_ERROR_IS_FATAL ANY)
        string (REGEX REPLACE "^ccache version ([0-9.]+).*" "\\1" _cxx_modules_ccache_version "${_cxx_modules_ccache_version}")
        if (_cxx_modules_ccache_version VERSION_LESS "4.14")
            message (FATAL_ERROR "ENABLE_CXX_MODULES requires ccache 4.14 or newer (found ${_cxx_modules_ccache_version}): older versions are not checked to include the modules in the cache key")
        endif ()
    elseif (NOT _cxx_modules_launcher_name STREQUAL "sccache")
        message (FATAL_ERROR "ENABLE_CXX_MODULES can be used only with the compiler caches sccache and ccache, not with the launcher ${_cxx_modules_launcher_arg}")
    endif ()
endforeach ()
if (NOT CMAKE_EXPORT_COMPILE_COMMANDS)
    message (FATAL_ERROR "ENABLE_CXX_MODULES requires CMAKE_EXPORT_COMPILE_COMMANDS: the modules are built with the flags of the importers from compile_commands.json")
endif ()

# The exports are written by a Clang plugin, which needs the headers and libraries of the same version of Clang.
find_program (LLVM_CONFIG NAMES "llvm-config-${COMPILER_VERSION_MAJOR}" "llvm-config")
if (NOT LLVM_CONFIG)
    message (FATAL_ERROR "ENABLE_CXX_MODULES requires llvm-config and the development files of Clang (for the plugin cmake/cxx_modules/export_plugin.cpp)")
endif ()
execute_process (COMMAND "${LLVM_CONFIG}" --version OUTPUT_VARIABLE _cxx_modules_llvm_version OUTPUT_STRIP_TRAILING_WHITESPACE COMMAND_ERROR_IS_FATAL ANY)
execute_process (COMMAND "${LLVM_CONFIG}" --includedir OUTPUT_VARIABLE _cxx_modules_llvm_includedir OUTPUT_STRIP_TRAILING_WHITESPACE COMMAND_ERROR_IS_FATAL ANY)
if (NOT _cxx_modules_llvm_version VERSION_EQUAL CMAKE_CXX_COMPILER_VERSION)
    message (FATAL_ERROR "ENABLE_CXX_MODULES: ${LLVM_CONFIG} is version ${_cxx_modules_llvm_version}, but the compiler is ${CMAKE_CXX_COMPILER_VERSION}; the plugin must be built for the compiler")
endif ()
if (NOT EXISTS "${_cxx_modules_llvm_includedir}/clang/AST/ASTConsumer.h")
    message (FATAL_ERROR "ENABLE_CXX_MODULES: no Clang headers in ${_cxx_modules_llvm_includedir}")
endif ()

find_package (Python3 REQUIRED COMPONENTS Interpreter)

set (CXX_MODULES_DIR "${CMAKE_BINARY_DIR}/cxx_modules")
set (_cxx_modules_source_dir "${CMAKE_SOURCE_DIR}/cmake/cxx_modules")
file (MAKE_DIRECTORY "${CXX_MODULES_DIR}")

# The source whose flags the modules are built with. `dbms` has the include directories of all libraries.
set (CXX_MODULES_REPRESENTATIVE_SOURCE "src/Interpreters/Context.cpp" CACHE STRING "The source whose compile flags the modules are built with")

# The plugin is loaded into the compiler, so it is built with the default C++ library of the host, not with ours.
set (_plugin "${CXX_MODULES_DIR}/export_plugin.so")
add_custom_command (
    OUTPUT "${_plugin}"
    COMMAND "${CMAKE_CXX_COMPILER}" -shared -fPIC -O1 -std=c++20 -fno-rtti "-I${_cxx_modules_llvm_includedir}"
        "${_cxx_modules_source_dir}/export_plugin.cpp" -o "${_plugin}"
    DEPENDS "${_cxx_modules_source_dir}/export_plugin.cpp"
    COMMENT "Building the Clang plugin that writes the exports of the module clickhouse"
    VERBATIM)

set (_generated
    "${CXX_MODULES_DIR}/flags.rsp"
    "${CXX_MODULES_DIR}/std.cppm"
    "${CXX_MODULES_DIR}/std.compat.cppm"
    "${CXX_MODULES_DIR}/clickhouse.cppm"
    "${CXX_MODULES_DIR}/prelude.h"
    "${CXX_MODULES_DIR}/own.h")
add_custom_command (
    OUTPUT ${_generated}
    COMMAND "${Python3_EXECUTABLE}" "${_cxx_modules_source_dir}/generate_module.py"
        "${CMAKE_SOURCE_DIR}" "${CMAKE_BINARY_DIR}" "${CXX_MODULES_DIR}" "${CMAKE_CXX_COMPILER}" "${_plugin}"
        "${CXX_MODULES_REPRESENTATIVE_SOURCE}"
    DEPENDS "${_plugin}" "${_cxx_modules_source_dir}/generate_module.py" "${_cxx_modules_source_dir}/headers.txt"
        "${_cxx_modules_source_dir}/libraries.txt" "${CMAKE_BINARY_DIR}/compile_commands.json"
    DEPFILE "${CXX_MODULES_DIR}/clickhouse.cppm.d"
    COMMENT "Generating the module clickhouse"
    VERBATIM)

function (_cxx_modules_precompile name source)
    set (deps ${ARGN})
    set (module_files)
    foreach (dep IN LISTS deps)
        list (APPEND module_files "-fmodule-file=${dep}=${CXX_MODULES_DIR}/${dep}.pcm")
    endforeach ()
    list (TRANSFORM deps PREPEND "${CXX_MODULES_DIR}/")
    list (TRANSFORM deps APPEND ".pcm")
    add_custom_command (
        OUTPUT "${CXX_MODULES_DIR}/${name}.pcm"
        COMMAND "${CMAKE_CXX_COMPILER}" "@${CXX_MODULES_DIR}/flags.rsp" -Wno-reserved-module-identifier ${module_files}
            -MD -MF "${CXX_MODULES_DIR}/${name}.pcm.d" --precompile -x c++-module "${source}" -o "${CXX_MODULES_DIR}/${name}.pcm"
        DEPENDS "${source}" "${CXX_MODULES_DIR}/flags.rsp" ${deps}
        DEPFILE "${CXX_MODULES_DIR}/${name}.pcm.d"
        COMMENT "Precompiling the module ${name}"
        VERBATIM)
    # The object of the module (its initializer).
    add_custom_command (
        OUTPUT "${CXX_MODULES_DIR}/${name}.o"
        COMMAND "${CMAKE_CXX_COMPILER}" "@${CXX_MODULES_DIR}/flags.rsp" -Wno-reserved-module-identifier ${module_files}
            -c "${CXX_MODULES_DIR}/${name}.pcm" -o "${CXX_MODULES_DIR}/${name}.o"
        DEPENDS "${CXX_MODULES_DIR}/${name}.pcm" ${deps}
        COMMENT "Compiling the module ${name}"
        VERBATIM)
endfunction ()

_cxx_modules_precompile (std "${CXX_MODULES_DIR}/std.cppm")
_cxx_modules_precompile (std.compat "${CXX_MODULES_DIR}/std.compat.cppm" std)
_cxx_modules_precompile (clickhouse "${CXX_MODULES_DIR}/clickhouse.cppm" std std.compat)

add_custom_target (cxx_modules DEPENDS
    "${CXX_MODULES_DIR}/std.pcm" "${CXX_MODULES_DIR}/std.compat.pcm" "${CXX_MODULES_DIR}/clickhouse.pcm"
    "${CXX_MODULES_DIR}/std.o" "${CXX_MODULES_DIR}/std.compat.o" "${CXX_MODULES_DIR}/clickhouse.o")

set (CXX_MODULES_IMPORT_OPTIONS
    "-fmodule-file=std=${CXX_MODULES_DIR}/std.pcm"
    "-fmodule-file=std.compat=${CXX_MODULES_DIR}/std.compat.pcm"
    "-fmodule-file=clickhouse=${CXX_MODULES_DIR}/clickhouse.pcm"
    # One argument: source properties do not support `SHELL:`.
    "--include=${CXX_MODULES_DIR}/prelude.h"
    # `#pragma clang attribute push` around includes of headers of the module applies to no declarations.
    -Wno-pragma-clang-attribute)
set (CXX_MODULES_IMPORT_DEPENDS "${CXX_MODULES_DIR}/clickhouse.pcm" "${CXX_MODULES_DIR}/prelude.h")

# Options that change the language options: a module can only be imported with the options it was built with, so
# targets and sources with these options do not import the modules.
set (_cxx_modules_incompatible_options "-fno-xray-instrument|-fno-builtin|-O0|-fno-exceptions|-fno-rtti|-std=")

# Other sources that do not import the modules (a regular expression).
# - `FunctionsConversion_reg.cpp`: with the module, the frame of `registerFunctionConversion` exceeds
#   `-Wframe-larger-than`;
# - `StorageJoin.cpp`: Clang 23 finds the implicit deduction guides of the alias template `std::__exception_guard`
#   (in `<any>`) twice and reports an ambiguous deduction.
set (_cxx_modules_excluded_sources "(FunctionsConversion_reg|StorageJoin)\\.cpp$")
set (CXX_MODULES_EXCLUDED_SOURCES "" CACHE STRING "More sources (a regular expression) that do not import the modules")
if (CXX_MODULES_EXCLUDED_SOURCES)
    string (APPEND _cxx_modules_excluded_sources "|${CXX_MODULES_EXCLUDED_SOURCES}")
endif ()

# Make every C++ source of the targets of a directory (and its subdirectories) import the modules.
function (_cxx_modules_apply dir)
    get_property (targets DIRECTORY "${dir}" PROPERTY BUILDSYSTEM_TARGETS)
    foreach (target IN LISTS targets)
        get_target_property (type ${target} TYPE)
        if (type STREQUAL "INTERFACE_LIBRARY" OR type STREQUAL "UTILITY")
            continue ()
        endif ()
        get_target_property (target_options ${target} COMPILE_OPTIONS)
        if (target_options MATCHES "${_cxx_modules_incompatible_options}")
            continue ()
        endif ()
        get_target_property (sources ${target} SOURCES)
        get_target_property (source_dir ${target} SOURCE_DIR)
        get_target_property (binary_dir ${target} BINARY_DIR)
        set (cxx_sources)
        foreach (source IN LISTS sources)
            if (source MATCHES "^\\$<" OR NOT source MATCHES "\\.(cpp|cc|cxx)$")
                continue ()
            endif ()
            if (source MATCHES "${_cxx_modules_excluded_sources}")
                continue ()
            endif ()
            # Relative paths of `set_property (SOURCE ... TARGET_DIRECTORY)` are relative to the current directory.
            # A relative source is in the source directory of the target, or generated in its binary directory.
            if (NOT IS_ABSOLUTE "${source}")
                if (EXISTS "${source_dir}/${source}")
                    set (source "${source_dir}/${source}")
                else ()
                    set (source "${binary_dir}/${source}")
                endif ()
            endif ()
            get_property (source_flags SOURCE "${source}" TARGET_DIRECTORY ${target} PROPERTY COMPILE_FLAGS)
            get_property (source_options SOURCE "${source}" TARGET_DIRECTORY ${target} PROPERTY COMPILE_OPTIONS)
            if ("${source_flags};${source_options}" MATCHES "${_cxx_modules_incompatible_options}")
                continue ()
            endif ()
            list (APPEND cxx_sources "${source}")
        endforeach ()
        if (NOT cxx_sources)
            continue ()
        endif ()
        set_property (SOURCE ${cxx_sources} TARGET_DIRECTORY ${target} APPEND PROPERTY COMPILE_OPTIONS ${CXX_MODULES_IMPORT_OPTIONS})
        # Clang loses the default arguments that a class of the module declares for a member function once the
        # translation unit defines the function out of line (see README.md). The header of the source (`X.h` for
        # `X.cpp`), included textually after the import, declares them again.
        # It is included only if it is a header of the module (`own.h` checks that).
        foreach (source IN LISTS cxx_sources)
            get_filename_component (source_path "${source}" DIRECTORY)
            get_filename_component (source_name "${source}" NAME_WE)
            if (EXISTS "${source_path}/${source_name}.h")
                set_property (SOURCE "${source}" TARGET_DIRECTORY ${target} APPEND PROPERTY COMPILE_OPTIONS "--include=${CXX_MODULES_DIR}/own.h")
                set_property (SOURCE "${source}" TARGET_DIRECTORY ${target} APPEND PROPERTY COMPILE_DEFINITIONS
                    "CLICKHOUSE_CXX_MODULES_OWN_HEADER=\"${CXX_MODULES_DIR}/stubs/own${source_path}/${source_name}.h\"")
            endif ()
        endforeach ()
        set_property (SOURCE ${cxx_sources} TARGET_DIRECTORY ${target} APPEND PROPERTY OBJECT_DEPENDS ${CXX_MODULES_IMPORT_DEPENDS})
        # The stubs must come before all other include directories. The sources of the target that do not import
        # the modules get the headers through `#include_next` in the stubs.
        target_include_directories (${target} BEFORE PRIVATE "${CXX_MODULES_DIR}/stubs/include")
        target_compile_options (${target} PRIVATE "$<$<COMPILE_LANGUAGE:CXX>:-Wno-shadow-header;-Wno-gnu-include-next>")
        add_dependencies (${target} cxx_modules)
    endforeach ()
    get_property (subdirs DIRECTORY "${dir}" PROPERTY SUBDIRECTORIES)
    foreach (subdir IN LISTS subdirs)
        _cxx_modules_apply ("${subdir}")
    endforeach ()
endfunction ()

function (_cxx_modules_apply_all)
    foreach (dir src programs utils)
        if (EXISTS "${CMAKE_SOURCE_DIR}/${dir}/CMakeLists.txt")
            _cxx_modules_apply ("${CMAKE_SOURCE_DIR}/${dir}")
        endif ()
    endforeach ()
    # The objects of the modules.
    set (objects "${CXX_MODULES_DIR}/std.o" "${CXX_MODULES_DIR}/std.compat.o" "${CXX_MODULES_DIR}/clickhouse.o")
    set_source_files_properties (${objects} PROPERTIES EXTERNAL_OBJECT TRUE GENERATED TRUE)
    add_library (_cxx_modules_objects STATIC ${objects})
    set_target_properties (_cxx_modules_objects PROPERTIES LINKER_LANGUAGE CXX)
    target_link_libraries (clickhouse_common_io PUBLIC _cxx_modules_objects)
endfunction ()
cmake_language (DEFER DIRECTORY "${CMAKE_SOURCE_DIR}" CALL _cxx_modules_apply_all)

message (STATUS "C++20 named modules: std, std.compat, clickhouse (flags of ${CXX_MODULES_REPRESENTATIVE_SOURCE})")
