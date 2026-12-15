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

patch_libarchive_source(archive_read_support_format_7zip.c
    [[/*
		 * PPMd is the only codec which can still produce output
		 * after its packed stream has been consumed: it is asked
		 * to flush the rest of the folder when called with no
		 * input. Returning here would skip that flush and leave
		 * the folder short, so let it through.
		 */
		if ((o_avail_in == 0 && zip->codec != _7Z_PPMD) ||
		    t_avail_out == 0) {]]
    [[/* PPMd and Deflate can still produce output after consuming all input. */
        if ((o_avail_in == 0 && zip->codec != _7Z_PPMD && zip->codec != _7Z_DEFLATE) ||
            t_avail_out == 0) {]])
