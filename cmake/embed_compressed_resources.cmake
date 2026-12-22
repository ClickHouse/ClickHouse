include_guard(GLOBAL)

# add_embedded_compressed_resources(<target>
#     NAMESPACE <C++ namespace>
#     HEADER <name of the generated header>
#     SOURCE_DIR <directory>
#     [FILES <path relative to SOURCE_DIR>...])
#
# Embeds files into the binary compressed with zstd. If FILES is not given, all files of SOURCE_DIR are taken, recursively.
#
# It creates the INTERFACE library <target>. The sources of a target that links with it can include <HEADER>,
# which defines `<NAMESPACE>::embedded_resources`: an array of `DB::EmbeddedResource` (see `src/Common/EmbeddedResource.h`)
# ordered by the paths of the files relative to SOURCE_DIR.
#
# The files are compressed and the header is generated at build time by `cmake/embed_compressed_resources_script.cmake`.
function(add_embedded_compressed_resources target)
    cmake_parse_arguments(PARSE_ARGV 1 ARG "" "NAMESPACE;HEADER;SOURCE_DIR" "FILES")

    foreach(argument NAMESPACE HEADER SOURCE_DIR)
        if(NOT ARG_${argument})
            message(FATAL_ERROR "add_embedded_compressed_resources(${target}): ${argument} is not specified")
        endif()
    endforeach()
    if(ARG_UNPARSED_ARGUMENTS)
        message(FATAL_ERROR "add_embedded_compressed_resources(${target}): unknown arguments ${ARG_UNPARSED_ARGUMENTS}")
    endif()

    set(script "${ClickHouse_SOURCE_DIR}/cmake/embed_compressed_resources_script.cmake")
    # The directory has only the generated header and the compressed files, so it is safe to add it to the include paths.
    set(output_dir "${CMAKE_CURRENT_BINARY_DIR}/${target}")
    set(generated_file "${output_dir}/${ARG_HEADER}")

    set(script_arguments
        "-DSOURCE_DIR=${ARG_SOURCE_DIR}"
        "-DCOMPRESSED_DIR=${output_dir}/compressed"
        "-DGENERATED_FILE=${generated_file}"
        "-DNAMESPACE=${ARG_NAMESPACE}")

    if(ARG_FILES)
        list(TRANSFORM ARG_FILES PREPEND "${ARG_SOURCE_DIR}/" OUTPUT_VARIABLE source_files)
        # A list cannot be passed in an argument as is: its separator separates the arguments of the command.
        list(JOIN ARG_FILES "|" resource_files)
        list(APPEND script_arguments "-DRESOURCE_FILES=${resource_files}")
    else()
        file(GLOB_RECURSE source_files CONFIGURE_DEPENDS "${ARG_SOURCE_DIR}/*")
    endif()

    file(MAKE_DIRECTORY "${output_dir}")

    add_custom_command(
        OUTPUT "${generated_file}"
        COMMAND ${CMAKE_COMMAND} ${script_arguments} -P "${script}"
        DEPENDS "${script}" ${source_files}
        COMMENT "Compressing the embedded resources of ${target}"
        VERBATIM)

    add_custom_target(${target}_gen DEPENDS "${generated_file}")

    add_library(${target} INTERFACE)
    target_include_directories(${target} SYSTEM INTERFACE "${output_dir}")
    add_dependencies(${target} ${target}_gen)
endfunction()
