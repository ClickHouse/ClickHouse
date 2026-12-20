option (ENABLE_LIBARCHIVE "Enable libarchive (reading .zip/.tar/... in the file, s3, ... table functions)" ON)

if (NOT ENABLE_LIBARCHIVE)
    message (STATUS "Not using libarchive")
    return()
endif ()

set (LIBRARY_DIR "${ClickHouse_SOURCE_DIR}/contrib/libarchive")

set(SRCS
    "${LIBRARY_DIR}/libarchive/archive_acl.c"
    "${LIBRARY_DIR}/libarchive/archive_check_magic.c"
    "${LIBRARY_DIR}/libarchive/archive_cmdline.c"
    "${LIBRARY_DIR}/libarchive/archive_crc32.c"
    "${LIBRARY_DIR}/libarchive/archive_cryptor.c"
    "${LIBRARY_DIR}/libarchive/archive_disk_acl_darwin.c"
    "${LIBRARY_DIR}/libarchive/archive_disk_acl_freebsd.c"
    "${LIBRARY_DIR}/libarchive/archive_disk_acl_linux.c"
    "${LIBRARY_DIR}/libarchive/archive_disk_acl_sunos.c"
    "${LIBRARY_DIR}/libarchive/archive_entry.c"
    "${LIBRARY_DIR}/libarchive/archive_entry_copy_bhfi.c"
    "${LIBRARY_DIR}/libarchive/archive_entry_sparse.c"
    "${LIBRARY_DIR}/libarchive/archive_entry_xattr.c"
    "${LIBRARY_DIR}/libarchive/archive_hmac.c"
    "${LIBRARY_DIR}/libarchive/archive_ppmd7.c"
    "${LIBRARY_DIR}/libarchive/archive_ppmd8.c"
    "${LIBRARY_DIR}/libarchive/archive_random.c"
    "${LIBRARY_DIR}/libarchive/archive_rb.c"
    "${LIBRARY_DIR}/libarchive/archive_read_add_passphrase.c"
    "${LIBRARY_DIR}/libarchive/archive_read.c"
    "${LIBRARY_DIR}/libarchive/archive_read_disk_entry_from_file.c"
    "${LIBRARY_DIR}/libarchive/archive_read_disk_posix.c"
    "${LIBRARY_DIR}/libarchive/archive_read_open_filename.c"
    "${LIBRARY_DIR}/libarchive/archive_read_support_filter_bzip2.c"
    "${LIBRARY_DIR}/libarchive/archive_read_support_filter_gzip.c"
    "${LIBRARY_DIR}/libarchive/archive_read_support_filter_lz4.c"
    "${LIBRARY_DIR}/libarchive/archive_read_support_filter_program.c"
    "${LIBRARY_DIR}/libarchive/archive_read_support_filter_xz.c"
    "${LIBRARY_DIR}/libarchive/archive_read_support_filter_zstd.c"
    "${LIBRARY_DIR}/libarchive/archive_read_support_format_7zip.c"
    "${LIBRARY_DIR}/libarchive/archive_read_support_format_tar.c"
    "${LIBRARY_DIR}/libarchive/archive_read_support_format_zip.c"
    "${LIBRARY_DIR}/libarchive/archive_string.c"
    "${LIBRARY_DIR}/libarchive/archive_string_sprintf.c"
    "${LIBRARY_DIR}/libarchive/archive_time.c"
    "${LIBRARY_DIR}/libarchive/archive_umask.c"
    "${LIBRARY_DIR}/libarchive/archive_util.c"
    "${LIBRARY_DIR}/libarchive/archive_virtual.c"
    "${LIBRARY_DIR}/libarchive/archive_windows.c"
    "${LIBRARY_DIR}/libarchive/archive_write_add_filter_bzip2.c"
    "${LIBRARY_DIR}/libarchive/archive_write_add_filter_gzip.c"
    "${LIBRARY_DIR}/libarchive/archive_write_add_filter_xz.c"
    "${LIBRARY_DIR}/libarchive/archive_write_add_filter_zstd.c"
    "${LIBRARY_DIR}/libarchive/archive_write.c"
    "${LIBRARY_DIR}/libarchive/archive_write_disk_posix.c"
    "${LIBRARY_DIR}/libarchive/archive_write_disk_windows.c"
    "${LIBRARY_DIR}/libarchive/archive_write_open_fd.c"
    "${LIBRARY_DIR}/libarchive/archive_write_open_filename.c"
    "${LIBRARY_DIR}/libarchive/archive_write_set_format_7zip.c"
    "${LIBRARY_DIR}/libarchive/archive_write_set_format.c"
    "${LIBRARY_DIR}/libarchive/archive_write_set_format_cpio_binary.c"
    "${LIBRARY_DIR}/libarchive/archive_write_set_format_cpio.c"
    "${LIBRARY_DIR}/libarchive/archive_write_set_format_cpio_newc.c"
    "${LIBRARY_DIR}/libarchive/archive_write_set_format_cpio_odc.c"
    "${LIBRARY_DIR}/libarchive/archive_write_set_format_filter_by_ext.c"
    "${LIBRARY_DIR}/libarchive/archive_write_set_format_gnutar.c"
    "${LIBRARY_DIR}/libarchive/archive_write_set_format_iso9660.c"
    "${LIBRARY_DIR}/libarchive/archive_write_set_format_mtree.c"
    "${LIBRARY_DIR}/libarchive/archive_write_set_format_pax.c"
    "${LIBRARY_DIR}/libarchive/archive_write_set_format_raw.c"
    "${LIBRARY_DIR}/libarchive/archive_write_set_format_shar.c"
    "${LIBRARY_DIR}/libarchive/archive_write_set_format_ustar.c"
    "${LIBRARY_DIR}/libarchive/archive_write_set_format_warc.c"
    "${LIBRARY_DIR}/libarchive/archive_write_set_format_xar.c"
    "${LIBRARY_DIR}/libarchive/archive_write_set_format_zip.c"
    "${LIBRARY_DIR}/libarchive/archive_write_set_passphrase.c"
    "${LIBRARY_DIR}/libarchive/filter_fork_posix.c"
    "${LIBRARY_DIR}/libarchive/filter_fork_windows.c"
    "${LIBRARY_DIR}/libarchive/xxhash.c"
)

# Only the illumos `config.h` enables the digests (`ARCHIVE_CRYPTO_*_OPENSSL`) that the `mtree` writer uses.
if (OS_SUNOS)
    list(APPEND SRCS "${LIBRARY_DIR}/libarchive/archive_digest.c")
endif ()

include("${CMAKE_CURRENT_SOURCE_DIR}/patches.cmake")

add_library(_libarchive ${SRCS})
if (OS_SUNOS)
    target_include_directories(_libarchive PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/illumos)
else()
    target_include_directories(_libarchive PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
endif()
target_include_directories(_libarchive PUBLIC "${LIBRARY_DIR}/libarchive")

target_compile_definitions(_libarchive PUBLIC
    HAVE_CONFIG_H
)

target_compile_options(_libarchive PRIVATE "-Wno-reserved-macro-identifier")

# LZMA is implemented in ClickHouse itself (see `src/IO/LZMA`), with the API of liblzma for the libraries like this one.
target_compile_definitions(_libarchive PRIVATE HAVE_LZMA_H=1 HAVE_LIBLZMA=1)
target_link_libraries(_libarchive PRIVATE clickhouse_lzma_compat)

if (TARGET ch_contrib::zlib)
    target_compile_definitions(_libarchive PRIVATE HAVE_ZLIB_H=1)
    target_link_libraries(_libarchive PRIVATE ch_contrib::zlib)
endif()

if (TARGET ch_contrib::zstd)
    target_compile_definitions(
        _libarchive PRIVATE
        HAVE_ZSTD_H=1
        HAVE_LIBZSTD=1
        HAVE_ZSTD_compressStream=1
        HAVE_ZSTD_minCLevel=1
    )
    target_link_libraries(_libarchive PRIVATE ch_contrib::zstd)
endif()

if (TARGET ch_contrib::bzip2)
    target_compile_definitions(_libarchive PRIVATE HAVE_BZLIB_H=1)
    target_link_libraries(_libarchive PRIVATE ch_contrib::bzip2)
else ()
    # Without the library, the bzip2 filter calls an external program.
    target_sources(_libarchive PRIVATE "${LIBRARY_DIR}/libarchive/archive_write_add_filter_program.c")
endif()

if (OS_LINUX)
    target_compile_definitions(
        _libarchive PRIVATE
            MAJOR_IN_SYSMACROS=1
            HAVE_LINUX_FS_H=1
            HAVE_STRUCT_STAT_ST_MTIM_TV_NSEC=1
            HAVE_LINUX_TYPES_H=1
            HAVE_SYS_STATFS_H=1
            HAVE_FUTIMESAT=1
            HAVE_ICONV=1
    )
endif()

add_library(ch_contrib::libarchive ALIAS _libarchive)
