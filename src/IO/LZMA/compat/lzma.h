#pragma once

/** A subset of the API of liblzma (XZ Utils) on top of the implementation in `IO/LZMA`.
  * It exists only for the third-party libraries that can use liblzma: `libarchive` and `minizip-ng`, written in C, and `avro`.
  * The code of ClickHouse uses `IO/LZMA/LZMA.h` instead.
  *
  * Only what these libraries need is here. The names, the values of the constants and the behaviour
  * are the same as in liblzma 5.8, with these differences:
  * - custom allocators and preset dictionaries are not supported;
  * - the only supported actions are `LZMA_RUN` and `LZMA_FINISH`;
  * - there is no multithreading.
  */

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/// This header is included from C, so it has to use `typedef`.
/// NOLINTBEGIN(modernize-use-using)

/// The version of liblzma that this API corresponds to.
#define LZMA_VERSION_MAJOR 5
#define LZMA_VERSION_MINOR 8
#define LZMA_VERSION_PATCH 4
#define LZMA_VERSION_STRING "5.8.4"
#define LZMA_VERSION (LZMA_VERSION_MAJOR * 10000000U + LZMA_VERSION_MINOR * 10000U + LZMA_VERSION_PATCH * 10U + 2U)

typedef unsigned char lzma_bool;

typedef uint64_t lzma_vli;
#define LZMA_VLI_MAX (UINT64_MAX / 2)
#define LZMA_VLI_UNKNOWN UINT64_MAX

typedef enum
{
    LZMA_OK = 0,
    LZMA_STREAM_END = 1,
    LZMA_NO_CHECK = 2,
    LZMA_UNSUPPORTED_CHECK = 3,
    LZMA_GET_CHECK = 4,
    LZMA_MEM_ERROR = 5,
    LZMA_MEMLIMIT_ERROR = 6,
    LZMA_FORMAT_ERROR = 7,
    LZMA_OPTIONS_ERROR = 8,
    LZMA_DATA_ERROR = 9,
    LZMA_BUF_ERROR = 10,
    LZMA_PROG_ERROR = 11
} lzma_ret;

typedef enum
{
    LZMA_RUN = 0,
    LZMA_SYNC_FLUSH = 1,
    LZMA_FULL_FLUSH = 2,
    LZMA_FINISH = 3,
    LZMA_FULL_BARRIER = 4
} lzma_action;

typedef enum
{
    LZMA_CHECK_NONE = 0,
    LZMA_CHECK_CRC32 = 1,
    LZMA_CHECK_CRC64 = 4,
    LZMA_CHECK_SHA256 = 10
} lzma_check;

#define LZMA_CHECK_ID_MAX 15

/// It is accepted for compatibility, but it is not used.
typedef struct
{
    void * (*alloc)(void * opaque, size_t nmemb, size_t size);
    void (*free)(void * opaque, void * ptr);
    void * opaque;
} lzma_allocator;

typedef struct lzma_internal_s lzma_internal;

typedef struct
{
    const uint8_t * next_in;
    size_t avail_in;
    uint64_t total_in;

    uint8_t * next_out;
    size_t avail_out;
    uint64_t total_out;

    const lzma_allocator * allocator;
    lzma_internal * internal;

    void * reserved_ptr1;
    void * reserved_ptr2;
    uint64_t reserved_int1;
    uint64_t reserved_int2;
} lzma_stream;

#define LZMA_STREAM_INIT { NULL, 0, 0, NULL, 0, 0, NULL, NULL, NULL, NULL, 0, 0 }

/// The filters.

#define LZMA_FILTERS_MAX 4

typedef struct
{
    lzma_vli id;
    void * options;
} lzma_filter;

#define LZMA_FILTER_DELTA UINT64_C(0x03)
#define LZMA_FILTER_X86 UINT64_C(0x04)
#define LZMA_FILTER_POWERPC UINT64_C(0x05)
#define LZMA_FILTER_IA64 UINT64_C(0x06)
#define LZMA_FILTER_ARM UINT64_C(0x07)
#define LZMA_FILTER_ARMTHUMB UINT64_C(0x08)
#define LZMA_FILTER_SPARC UINT64_C(0x09)
#define LZMA_FILTER_ARM64 UINT64_C(0x0A)
#define LZMA_FILTER_RISCV UINT64_C(0x0B)
#define LZMA_FILTER_LZMA2 UINT64_C(0x21)
#define LZMA_FILTER_LZMA1 UINT64_C(0x4000000000000001)
#define LZMA_FILTER_LZMA1EXT UINT64_C(0x4000000000000002)

typedef enum
{
    LZMA_MF_HC3 = 0x03,
    LZMA_MF_HC4 = 0x04,
    LZMA_MF_BT2 = 0x12,
    LZMA_MF_BT3 = 0x13,
    LZMA_MF_BT4 = 0x14
} lzma_match_finder;

typedef enum
{
    LZMA_MODE_FAST = 1,
    LZMA_MODE_NORMAL = 2
} lzma_mode;

#define LZMA_DICT_SIZE_MIN UINT32_C(4096)
#define LZMA_DICT_SIZE_DEFAULT (UINT32_C(1) << 23)
#define LZMA_LCLP_MIN 0
#define LZMA_LCLP_MAX 4
#define LZMA_LC_DEFAULT 3
#define LZMA_LP_DEFAULT 0
#define LZMA_PB_MIN 0
#define LZMA_PB_MAX 4
#define LZMA_PB_DEFAULT 2
#define LZMA_LZMA1EXT_ALLOW_EOPM UINT32_C(0x01)

typedef struct
{
    uint32_t dict_size;
    const uint8_t * preset_dict;
    uint32_t preset_dict_size;
    uint32_t lc;
    uint32_t lp;
    uint32_t pb;
    lzma_mode mode;
    uint32_t nice_len;
    lzma_match_finder mf;
    uint32_t depth;
    uint32_t ext_flags;
    uint32_t ext_size_low;
    uint32_t ext_size_high;
    uint32_t reserved_int4;
    uint32_t reserved_int5;
    uint32_t reserved_int6;
    void * reserved_ptr1;
    void * reserved_ptr2;
} lzma_options_lzma;

typedef enum
{
    LZMA_DELTA_TYPE_BYTE = 0
} lzma_delta_type;

#define LZMA_DELTA_DIST_MIN 1
#define LZMA_DELTA_DIST_MAX 256

typedef struct
{
    lzma_delta_type type;
    uint32_t dist;
    uint32_t reserved_int1;
    uint32_t reserved_int2;
    void * reserved_ptr1;
    void * reserved_ptr2;
} lzma_options_delta;

typedef struct
{
    uint32_t start_offset;
} lzma_options_bcj;

#define LZMA_PRESET_DEFAULT UINT32_C(6)
#define LZMA_PRESET_LEVEL_MASK UINT32_C(0x1F)
#define LZMA_PRESET_EXTREME (UINT32_C(1) << 31)

/// The flags of the decoders.
#define LZMA_TELL_NO_CHECK UINT32_C(0x01)
#define LZMA_TELL_UNSUPPORTED_CHECK UINT32_C(0x02)
#define LZMA_TELL_ANY_CHECK UINT32_C(0x04)
#define LZMA_CONCATENATED UINT32_C(0x08)
#define LZMA_IGNORE_CHECK UINT32_C(0x10)

/// Fills the options from a preset. Returns true if the preset is not supported.
lzma_bool lzma_lzma_preset(lzma_options_lzma * options, uint32_t preset);

lzma_ret lzma_stream_decoder(lzma_stream * strm, uint64_t memlimit, uint32_t flags);
lzma_ret lzma_alone_decoder(lzma_stream * strm, uint64_t memlimit);
lzma_ret lzma_raw_decoder(lzma_stream * strm, const lzma_filter * filters);

lzma_ret lzma_stream_encoder(lzma_stream * strm, const lzma_filter * filters, lzma_check check);
lzma_ret lzma_easy_encoder(lzma_stream * strm, uint32_t preset, lzma_check check);
lzma_ret lzma_alone_encoder(lzma_stream * strm, const lzma_options_lzma * options);
lzma_ret lzma_raw_encoder(lzma_stream * strm, const lzma_filter * filters);

lzma_ret lzma_code(lzma_stream * strm, lzma_action action);
void lzma_end(lzma_stream * strm);
uint64_t lzma_memusage(const lzma_stream * strm);

/// The properties of a filter in the form they are stored in the containers. The options are allocated with `malloc`.
lzma_ret lzma_properties_size(uint32_t * size, const lzma_filter * filter);
lzma_ret lzma_properties_encode(const lzma_filter * filter, uint8_t * props);
lzma_ret lzma_properties_decode(lzma_filter * filter, const lzma_allocator * allocator, const uint8_t * props, size_t props_size);

uint32_t lzma_crc32(const uint8_t * buf, size_t size, uint32_t crc);
uint64_t lzma_crc64(const uint8_t * buf, size_t size, uint64_t crc);

uint32_t lzma_version_number(void);
const char * lzma_version_string(void);

/// NOLINTEND(modernize-use-using)

#ifdef __cplusplus
}
#endif
