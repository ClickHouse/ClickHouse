# Apply the fixes for `libarchive` 3.8.10 in the build directory. Recheck each fix on the next update.
function (patch_libarchive_source filename before after)
    set(source "${LIBRARY_DIR}/libarchive/${filename}")
    set(output "${CMAKE_CURRENT_BINARY_DIR}/${filename}")
    set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS "${source}")
    file(READ "${source}" original)
    string(REPLACE "${before}" "${after}" patched "${original}")
    if (patched STREQUAL original)
        message(FATAL_ERROR "Review the libarchive patch for ${filename}")
    endif()
    file(GENERATE OUTPUT "${output}" CONTENT "${patched}")
    list(REMOVE_ITEM SRCS "${source}")
    list(APPEND SRCS "${output}")
    set(SRCS "${SRCS}" PARENT_SCOPE)
endfunction()

# A fatal write skips the close callbacks. Free any live compressor without retrying the failed output.
patch_libarchive_source(archive_write_add_filter_gzip.c
    "free(gzip->compressed);"
    [[if (gzip->stream.state != NULL)
            (void)deflateEnd(&gzip->stream);
        free(gzip->compressed);]])
patch_libarchive_source(archive_write_add_filter_xz.c
    "free(xz->compressed);"
    [[if (xz->stream.internal != NULL)
            lzma_end(&xz->stream);
        free(xz->compressed);]])
