#pragma once

/** A subset of the API of libbzip2 for the third-party libraries that are written in C or against this API:
  * `libarchive` and the filters of Boost.Iostreams that are used by `avro`.
  * The implementation is in `IO/Bzip2`, see `IO/Bzip2/Bzip2.h`; the code of ClickHouse uses it directly.
  *
  * The differences from libbzip2:
  * - the functions that work with `FILE` are absent;
  * - the memory is not allocated with the functions of `bz_stream`, they are ignored;
  * - `verbosity`, `workFactor` and `small` are checked and do not change anything;
  * - after a flush, the last bits of the block that do not make a whole byte are kept until the next block,
  *   and libbzip2 keeps up to three more bytes; the whole stream is the same.
  */

#ifdef __cplusplus
extern "C" {
#endif

#define BZ_RUN 0
#define BZ_FLUSH 1
#define BZ_FINISH 2

#define BZ_OK 0
#define BZ_RUN_OK 1
#define BZ_FLUSH_OK 2
#define BZ_FINISH_OK 3
#define BZ_STREAM_END 4
#define BZ_SEQUENCE_ERROR (-1)
#define BZ_PARAM_ERROR (-2)
#define BZ_MEM_ERROR (-3)
#define BZ_DATA_ERROR (-4)
#define BZ_DATA_ERROR_MAGIC (-5)
#define BZ_IO_ERROR (-6)
#define BZ_UNEXPECTED_EOF (-7)
#define BZ_OUTBUFF_FULL (-8)
#define BZ_CONFIG_ERROR (-9)

typedef struct
{
    char * next_in;
    unsigned int avail_in;
    unsigned int total_in_lo32;
    unsigned int total_in_hi32;

    char * next_out;
    unsigned int avail_out;
    unsigned int total_out_lo32;
    unsigned int total_out_hi32;

    void * state;

    void * (*bzalloc)(void *, int, int);
    void (*bzfree)(void *, void *);
    void * opaque;
} bz_stream;

int BZ2_bzCompressInit(bz_stream * strm, int blockSize100k, int verbosity, int workFactor);
int BZ2_bzCompress(bz_stream * strm, int action);
int BZ2_bzCompressEnd(bz_stream * strm);

int BZ2_bzDecompressInit(bz_stream * strm, int verbosity, int small);
int BZ2_bzDecompress(bz_stream * strm);
int BZ2_bzDecompressEnd(bz_stream * strm);

int BZ2_bzBuffToBuffCompress(
    char * dest, unsigned int * destLen, char * source, unsigned int sourceLen, int blockSize100k, int verbosity, int workFactor);
int BZ2_bzBuffToBuffDecompress(char * dest, unsigned int * destLen, char * source, unsigned int sourceLen, int small, int verbosity);

const char * BZ2_bzlibVersion(void);

#ifdef __cplusplus
}
#endif
