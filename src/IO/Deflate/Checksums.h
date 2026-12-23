#pragma once

#include <base/types.h>


/** The checksums of the zlib (RFC 1950) and gzip (RFC 1952) formats.
  * The results are bit-identical to the functions of zlib with the same names.
  * The functions are safe to call from any thread and never read outside of [data, data + size).
  */
namespace DB::Deflate
{

/** CRC-32 of zlib and gzip (polynomial 0xEDB88320, reflected). Start with 0; pass the previous result to continue:
  * `crc32(crc32(0, a, size_a), b, size_b)` is the checksum of the concatenation of `a` and `b`.
  */
UInt32 crc32(UInt32 crc, const void * data, size_t size);

/// CRC32C (Castagnoli, polynomial 0x82F63B78, reflected): the checksum of Kafka, Pulsar, HDFS, the framing format
/// of Snappy, Google Cloud Storage and others. It is not a part of zlib or gzip, but it is the same algorithm with another
/// polynomial, so it is calculated by the same code. Start with 0; pass the previous result to continue, as with `crc32`.
/// The results are the same as of `crc32c::Extend` of Google's library `crc32c`.
UInt32 crc32c(UInt32 crc, const void * data, size_t size);

/** Adler-32 of zlib. Start with 1; pass the previous result to continue.
  * Both 16-bit halves of the result are less than 65521. A half of the initial value that is not less than 65521
  * is taken modulo 65521, as in zlib.
  */
UInt32 adler32(UInt32 adler, const void * data, size_t size);

/** The checksum of a concatenation, given the checksums of the two parts and the length of the second one:
  * `crc32Combine(crc32(0, a, size_a), crc32(0, b, size_b), size_b) == crc32(crc32(0, a, size_a), b, size_b)`.
  * It takes time proportional to the logarithm of `len2`, without looking at the data.
  */
UInt32 crc32Combine(UInt32 crc1, UInt32 crc2, UInt64 len2);

/// The same for Adler-32: `adler32Combine(adler32(1, a, size_a), adler32(1, b, size_b), size_b)`.
UInt32 adler32Combine(UInt32 adler1, UInt32 adler2, UInt64 len2);

}
