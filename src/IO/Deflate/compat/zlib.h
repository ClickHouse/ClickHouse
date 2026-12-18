#pragma once

/** The API of zlib, implemented on top of the DEFLATE library of ClickHouse (see IO/Deflate/Deflate.h).
  *
  * It is for the third-party libraries that are written against zlib: the code of ClickHouse itself uses
  * the C++ interface. Only the part of the API that these libraries need is provided; there are no `gz*` functions
  * for files, no `inflateBack`, and no functions to fine-tune or to copy a stream.
  *
  * The declarations follow the interface of zlib by Jean-loup Gailly and Mark Adler; the implementation is independent.
  */

#ifndef ZLIB_H
#define ZLIB_H
#define ZLIB_H_

#include <zconf.h>

#ifdef __cplusplus
extern "C" {
#endif

/// Some libraries check that the version is not older than a certain one, or just print it.
#define ZLIB_VERSION "1.3.1"
#define ZLIB_VERNUM 0x1310
#define ZLIB_VER_MAJOR 1
#define ZLIB_VER_MINOR 3
#define ZLIB_VER_REVISION 1
#define ZLIB_VER_SUBREVISION 0

typedef voidpf (*alloc_func)(voidpf opaque, uInt items, uInt size);
typedef void (*free_func)(voidpf opaque, voidpf address);

struct internal_state;

typedef struct z_stream_s
{
    z_const Bytef * next_in;      /* next input byte */
    uInt avail_in;                /* number of bytes available at next_in */
    uLong total_in;               /* total number of input bytes read so far */

    Bytef * next_out;             /* next output byte will go here */
    uInt avail_out;               /* remaining free space at next_out */
    uLong total_out;              /* total number of bytes output so far */

    z_const char * msg;           /* last error message, NULL if no error */
    struct internal_state * state; /* not visible by applications */

    alloc_func zalloc;            /* used to allocate the internal state */
    free_func zfree;              /* used to free the internal state */
    voidpf opaque;                /* private data object passed to zalloc and zfree */

    int data_type;                /* for inflate: the number of unused bits of the last byte, plus 64 in the last block, plus 128 at a block boundary */
    uLong adler;                  /* Adler-32 or CRC-32 value of the uncompressed data */
    uLong reserved;               /* reserved for future use */
} z_stream;

typedef z_stream * z_streamp;

/* Allowed flush values */
#define Z_NO_FLUSH 0
#define Z_PARTIAL_FLUSH 1
#define Z_SYNC_FLUSH 2
#define Z_FULL_FLUSH 3
#define Z_FINISH 4
#define Z_BLOCK 5
#define Z_TREES 6

/* Return codes. Negative values are errors, positive values are used for special but normal events. */
#define Z_OK 0
#define Z_STREAM_END 1
#define Z_NEED_DICT 2
#define Z_ERRNO (-1)
#define Z_STREAM_ERROR (-2)
#define Z_DATA_ERROR (-3)
#define Z_MEM_ERROR (-4)
#define Z_BUF_ERROR (-5)
#define Z_VERSION_ERROR (-6)

/* Compression levels */
#define Z_NO_COMPRESSION 0
#define Z_BEST_SPEED 1
#define Z_BEST_COMPRESSION 9
#define Z_DEFAULT_COMPRESSION (-1)

/* Compression strategies */
#define Z_FILTERED 1
#define Z_HUFFMAN_ONLY 2
#define Z_RLE 3
#define Z_FIXED 4
#define Z_DEFAULT_STRATEGY 0

/* Possible values of the data_type field for deflate */
#define Z_BINARY 0
#define Z_TEXT 1
#define Z_ASCII Z_TEXT
#define Z_UNKNOWN 2

/* The deflate compression method (the only one supported) */
#define Z_DEFLATED 8

#define Z_NULL 0

ZEXTERN const char * ZEXPORT zlibVersion(void);
ZEXTERN uLong ZEXPORT zlibCompileFlags(void);
ZEXTERN const char * ZEXPORT zError(int err);

/** Compression.
  *
  * `windowBits` is from 9 to 15 for the zlib container, the same plus 16 for the gzip container,
  * and the same negated for a raw stream. `memLevel` is accepted and ignored.
  * `deflate` buffers the input: the compressed data appears in the output when enough of the input is gathered,
  * or when a flush is requested.
  */
ZEXTERN int ZEXPORT deflateInit_(z_streamp strm, int level, const char * version, int stream_size);
ZEXTERN int ZEXPORT deflateInit2_(
    z_streamp strm, int level, int method, int windowBits, int memLevel, int strategy, const char * version, int stream_size);
ZEXTERN int ZEXPORT deflate(z_streamp strm, int flush);
ZEXTERN int ZEXPORT deflateEnd(z_streamp strm);
ZEXTERN int ZEXPORT deflateReset(z_streamp strm);
ZEXTERN int ZEXPORT deflateSetDictionary(z_streamp strm, const Bytef * dictionary, uInt dictLength);
ZEXTERN uLong ZEXPORT deflateBound(z_streamp strm, uLong sourceLen);

/** Decompression.
  *
  * `windowBits` is from 8 to 15 for the zlib container, the same plus 16 for the gzip container,
  * the same plus 32 to detect one of these two containers by the header, and the same negated for a raw stream;
  * 0 means the size of the window from the header of the zlib container.
  */
ZEXTERN int ZEXPORT inflateInit_(z_streamp strm, const char * version, int stream_size);
ZEXTERN int ZEXPORT inflateInit2_(z_streamp strm, int windowBits, const char * version, int stream_size);
ZEXTERN int ZEXPORT inflate(z_streamp strm, int flush);
ZEXTERN int ZEXPORT inflateEnd(z_streamp strm);
ZEXTERN int ZEXPORT inflateReset(z_streamp strm);
ZEXTERN int ZEXPORT inflateReset2(z_streamp strm, int windowBits);
ZEXTERN int ZEXPORT inflateSetDictionary(z_streamp strm, const Bytef * dictionary, uInt dictLength);

/** Compression and decompression of a whole buffer in the zlib container. */
ZEXTERN int ZEXPORT compress(Bytef * dest, uLongf * destLen, const Bytef * source, uLong sourceLen);
ZEXTERN int ZEXPORT compress2(Bytef * dest, uLongf * destLen, const Bytef * source, uLong sourceLen, int level);
ZEXTERN uLong ZEXPORT compressBound(uLong sourceLen);
ZEXTERN int ZEXPORT uncompress(Bytef * dest, uLongf * destLen, const Bytef * source, uLong sourceLen);
ZEXTERN int ZEXPORT uncompress2(Bytef * dest, uLongf * destLen, const Bytef * source, uLong * sourceLen);

/** Checksums. To get the initial value, pass a null buffer. */
ZEXTERN uLong ZEXPORT adler32(uLong adler, const Bytef * buf, uInt len);
ZEXTERN uLong ZEXPORT adler32_z(uLong adler, const Bytef * buf, z_size_t len);
ZEXTERN uLong ZEXPORT adler32_combine(uLong adler1, uLong adler2, z_off_t len2);
ZEXTERN uLong ZEXPORT crc32(uLong crc, const Bytef * buf, uInt len);
ZEXTERN uLong ZEXPORT crc32_z(uLong crc, const Bytef * buf, z_size_t len);
ZEXTERN uLong ZEXPORT crc32_combine(uLong crc1, uLong crc2, z_off_t len2);

#define deflateInit(strm, level) deflateInit_((strm), (level), ZLIB_VERSION, (int)sizeof(z_stream))
#define inflateInit(strm) inflateInit_((strm), ZLIB_VERSION, (int)sizeof(z_stream))
#define deflateInit2(strm, level, method, windowBits, memLevel, strategy) \
    deflateInit2_((strm), (level), (method), (windowBits), (memLevel), (strategy), ZLIB_VERSION, (int)sizeof(z_stream))
#define inflateInit2(strm, windowBits) inflateInit2_((strm), (windowBits), ZLIB_VERSION, (int)sizeof(z_stream))

#ifdef __cplusplus
}
#endif

#endif /* ZLIB_H */
