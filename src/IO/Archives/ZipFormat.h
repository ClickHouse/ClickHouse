#pragma once

#include <base/types.h>


/** The constants of the ZIP file format (APPNOTE.TXT by PKWARE), as much of it as ClickHouse reads and writes.
  *
  * An archive is a sequence of entries followed by the central directory:
  *
  *     [local file header 1] [encryption header 1] [file data 1] [data descriptor 1]
  *     ...
  *     [central directory header 1] ... [central directory header n]
  *     [Zip64 end of central directory record] [Zip64 end of central directory locator]
  *     [end of central directory record]
  *
  * All numbers are little-endian. The central directory is the source of truth: an archive is read from its end.
  */
namespace DB::ZipFormat
{

constexpr UInt32 LOCAL_FILE_HEADER_SIGNATURE = 0x04034b50;
constexpr UInt32 CENTRAL_DIRECTORY_HEADER_SIGNATURE = 0x02014b50;
constexpr UInt32 DIGITAL_SIGNATURE_SIGNATURE = 0x05054b50;
constexpr UInt32 END_OF_CENTRAL_DIRECTORY_SIGNATURE = 0x06054b50;
constexpr UInt32 ZIP64_END_OF_CENTRAL_DIRECTORY_SIGNATURE = 0x06064b50;
constexpr UInt32 ZIP64_END_OF_CENTRAL_DIRECTORY_LOCATOR_SIGNATURE = 0x07064b50;
constexpr UInt32 DATA_DESCRIPTOR_SIGNATURE = 0x08074b50;

/// The sizes of the fixed parts of the records.
constexpr size_t LOCAL_FILE_HEADER_SIZE = 30;
constexpr size_t CENTRAL_DIRECTORY_HEADER_SIZE = 46;
constexpr size_t END_OF_CENTRAL_DIRECTORY_SIZE = 22;
constexpr size_t ZIP64_END_OF_CENTRAL_DIRECTORY_SIZE = 56;
constexpr size_t ZIP64_END_OF_CENTRAL_DIRECTORY_LOCATOR_SIZE = 20;

/// The offsets of the lengths of the name and of the extra field in a local file header.
constexpr size_t LOCAL_FILE_HEADER_NAME_LENGTH_OFFSET = 26;
constexpr size_t LOCAL_FILE_HEADER_EXTRA_LENGTH_OFFSET = 28;

/// A 16-bit or a 32-bit field with all bits set means that the value is in the Zip64 structures.
constexpr UInt16 SATURATED_16 = 0xFFFF;
constexpr UInt32 SATURATED_32 = 0xFFFFFFFF;

/// The general purpose bit flag.
constexpr UInt16 FLAG_ENCRYPTED = 1 << 0;
/// For the method `deflate`, the bits 1 and 2 tell the compression level, for information only.
constexpr UInt16 FLAG_DEFLATE_MAXIMUM = 1 << 1;
constexpr UInt16 FLAG_DEFLATE_FAST = 1 << 2;
constexpr UInt16 FLAG_DEFLATE_SUPER_FAST = FLAG_DEFLATE_MAXIMUM | FLAG_DEFLATE_FAST;
/// For the method `lzma`, the bit 1 tells that the stream ends with an end-of-stream marker.
constexpr UInt16 FLAG_LZMA_END_OF_STREAM_MARKER = 1 << 1;
/// The checksum and the sizes are in the data descriptor after the data instead of the local file header.
constexpr UInt16 FLAG_DATA_DESCRIPTOR = 1 << 3;
/// The strong encryption of PKWARE: not supported.
constexpr UInt16 FLAG_STRONG_ENCRYPTION = 1 << 6;
/// The name is in UTF-8.
constexpr UInt16 FLAG_UTF8 = 1 << 11;
/// The central directory is encrypted and the local headers are masked: not supported.
constexpr UInt16 FLAG_MASKED_LOCAL_HEADERS = 1 << 13;

/// Compression methods.
constexpr UInt16 METHOD_STORE = 0;
constexpr UInt16 METHOD_DEFLATE = 8;
constexpr UInt16 METHOD_BZIP2 = 12;
constexpr UInt16 METHOD_LZMA = 14;
/// The number of the method `zstd` in the version 6.3.7 of the specification. The version 6.3.8 has replaced it by 93,
/// but there are archives with it: it is accepted when reading.
constexpr UInt16 METHOD_ZSTD_DEPRECATED = 20;
constexpr UInt16 METHOD_ZSTD = 93;
constexpr UInt16 METHOD_XZ = 95;
/// Not a compression method: the entry is encrypted with AES, and the real method is in the extra field.
constexpr UInt16 METHOD_AES = 99;

/// The "version needed to extract" of the features.
constexpr UInt16 VERSION_DEFAULT = 20;
constexpr UInt16 VERSION_ZIP64 = 45;
constexpr UInt16 VERSION_BZIP2 = 46;
constexpr UInt16 VERSION_AES = 51;
constexpr UInt16 VERSION_LZMA = 63;

/// The "version made by": the upper byte is the host system (3 is Unix), the lower byte is the version of the specification.
constexpr UInt16 VERSION_MADE_BY = (3 << 8) | 63;

/// The identifiers of the records of an extra field. Every record is: identifier (2 bytes), size (2 bytes), data.
constexpr UInt16 EXTRA_FIELD_ZIP64 = 0x0001;
constexpr UInt16 EXTRA_FIELD_AES = 0x9901;

constexpr size_t EXTRA_FIELD_HEADER_SIZE = 4;
constexpr size_t EXTRA_FIELD_AES_DATA_SIZE = 7;

/// The versions of the AES encryption of WinZip: AE-1 keeps the CRC-32 of the data, AE-2 has zero instead of it.
constexpr UInt16 AES_VERSION_1 = 1;
constexpr UInt16 AES_VERSION_2 = 2;

}
