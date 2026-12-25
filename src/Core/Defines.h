#pragma once

#include <base/defines.h>
#include <base/types.h>
#include <base/unit.h>

namespace DB
{

static constexpr auto DBMS_DEFAULT_PORT = 9000;
static constexpr auto DBMS_DEFAULT_SECURE_PORT = 9440;
static constexpr auto DBMS_DEFAULT_HTTP_PORT = 8123;

static constexpr auto DBMS_DEFAULT_CONNECT_TIMEOUT_SEC = 10;
static constexpr auto DBMS_DEFAULT_SEND_TIMEOUT_SEC = 300;
static constexpr auto DBMS_DEFAULT_RECEIVE_TIMEOUT_SEC = 300;

/// Timeout for synchronous request-result protocol call (like Ping or TablesStatus).
static constexpr auto DBMS_DEFAULT_SYNC_REQUEST_TIMEOUT_SEC = 5;
static constexpr auto DBMS_DEFAULT_POLL_INTERVAL = 10;

/// The size of the I/O buffer by default.
static constexpr auto DBMS_DEFAULT_BUFFER_SIZE = 1048576ULL;

/// The initial size of adaptive I/O buffer by default.
static constexpr auto DBMS_DEFAULT_INITIAL_ADAPTIVE_BUFFER_SIZE = 16384ULL;

static constexpr auto PADDING_FOR_SIMD = 64;

/** Which blocks by default read the data (by number of rows).
  * Smaller values give better cache locality, less consumption of RAM, but more overhead to process the query.
  */
static constexpr auto DEFAULT_BLOCK_SIZE
    = 65409; /// 65536 - PADDING_FOR_SIMD - (PADDING_FOR_SIMD - 1) bytes padding that we usually have in = arrays

/** Which blocks should be formed for insertion into the table, if we control the formation of blocks.
  * (Sometimes the blocks are inserted exactly such blocks that have been read / transmitted from the outside, and this parameter does not affect their size.)
  * More than DEFAULT_BLOCK_SIZE, because in some tables a block of data on the disk is created for each block (quite a big thing),
  *  and if the parts were small, then it would be costly then to combine them.
  */
static constexpr auto DEFAULT_INSERT_BLOCK_SIZE
    = 1048449; /// 1048576 - PADDING_FOR_SIMD - (PADDING_FOR_SIMD - 1) bytes padding that we usually have in arrays

/// Defaults and the 128 KiB floor for the experimental `ReaderExecutor` window, block, and
/// connection tunables (`use_reader_executor`). The `reader_executor_*` settings, their
/// `ReadSettings` mapping, the validation, and the executor `Options` share these constants.
/// One definition stops the values from drifting apart.
static constexpr size_t DEFAULT_READER_EXECUTOR_WINDOW_SIZE = 8 * 1_MiB;
static constexpr size_t DEFAULT_READER_EXECUTOR_BLOCK_SIZE = 1_MiB;
static constexpr size_t DEFAULT_READER_EXECUTOR_MIN_BYTES_FOR_SEEK = 2 * 1_MiB;
static constexpr size_t DEFAULT_READER_EXECUTOR_MAX_TAIL_FOR_DRAIN = 1_MiB;
/// How far ahead the `ReaderExecutor` resolves cache residency into its held `ReadPlan` (a cheap
/// probe, not a read) so one resolve serves many windows.
static constexpr size_t DEFAULT_READER_EXECUTOR_PLAN_LOOK_AHEAD = 16_MiB;
static constexpr size_t MIN_READER_EXECUTOR_SIZE = 128_KiB;
static constexpr size_t MAX_READER_EXECUTOR_SIZE = 40_MiB;

/// The default memory-pressure thresholds, as a percent of a memory tracker's hard limit. Shared by the
/// `reader_executor_memory_pressure_*_level_pct` settings and the monitor's built-in thresholds, which are
/// what `clickhouse-local` classifies against - it never applies the settings.
static constexpr UInt64 DEFAULT_MEMORY_PRESSURE_ELEVATED_PCT = 75;
static constexpr UInt64 DEFAULT_MEMORY_PRESSURE_HIGH_PCT = 90;
static constexpr UInt64 DEFAULT_MEMORY_PRESSURE_CRITICAL_PCT = 95;

static constexpr auto SHOW_CHARS_ON_SYNTAX_ERROR = ptrdiff_t(160);
/// each period reduces the error counter by 2 times
/// too short a period can cause errors to disappear immediately after creation.
static constexpr auto DBMS_CONNECTION_POOL_WITH_FAILOVER_DEFAULT_DECREASE_ERROR_PERIOD = 60;
/// replica error max cap, this is to prevent replica from accumulating too many errors and taking too long to recover.
static constexpr auto DBMS_CONNECTION_POOL_WITH_FAILOVER_MAX_ERROR_COUNT = 1000;

/// The boundary on which the blocks for asynchronous file operations should be aligned.
static constexpr auto DEFAULT_AIO_FILE_BLOCK_SIZE = 4096;

static constexpr auto DEFAULT_HTTP_READ_BUFFER_TIMEOUT = 30;
static constexpr auto DEFAULT_HTTP_READ_BUFFER_CONNECTION_TIMEOUT = 1;
/// Maximum number of http-connections between two endpoints
/// the number is unmotivated
static constexpr auto DEFAULT_COUNT_OF_HTTP_CONNECTIONS_PER_ENDPOINT = 15;

static constexpr auto DEFAULT_TCP_KEEP_ALIVE_TIMEOUT = 290;
static constexpr auto DEFAULT_HTTP_KEEP_ALIVE_TIMEOUT = 30;
static constexpr auto DEFAULT_HTTP_KEEP_ALIVE_MAX_REQUEST = 1000;

static constexpr auto DBMS_DEFAULT_PATH = "/var/lib/clickhouse/";

/// Actually, there may be multiple acquisitions of different locks for a given table within one query.
/// Check with IStorage class for the list of possible locks
static constexpr auto DBMS_DEFAULT_LOCK_ACQUIRE_TIMEOUT_SEC = 120;

/// Default limit on recursion depth of recursive descend parser.
static constexpr auto DBMS_DEFAULT_MAX_PARSER_DEPTH = 1000;
/// Default limit on the amount of backtracking of recursive descend parser.
static constexpr auto DBMS_DEFAULT_MAX_PARSER_BACKTRACKS = 1000000;

/// Default limit on recursive CTE evaluation depth.
static constexpr auto DBMS_RECURSIVE_CTE_MAX_EVALUATION_DEPTH = 1000;

/// Default limit on query size.
static constexpr auto DBMS_DEFAULT_MAX_QUERY_SIZE = 262144;

/// Max depth of hierarchical dictionary
static constexpr auto DBMS_HIERARCHICAL_DICTIONARY_MAX_DEPTH = 1000;


/// Default maximum (total and entry) sizes and policies of various caches
static constexpr auto DEFAULT_UNCOMPRESSED_CACHE_POLICY = "SLRU";
static constexpr auto DEFAULT_UNCOMPRESSED_CACHE_MAX_SIZE = 0_MiB;
static constexpr auto DEFAULT_UNCOMPRESSED_CACHE_SIZE_RATIO = 0.5l;
static constexpr auto DEFAULT_MARK_CACHE_POLICY = "SLRU";
static constexpr auto DEFAULT_MARK_CACHE_MAX_SIZE = 5_GiB;
static constexpr auto DEFAULT_MARK_CACHE_SIZE_RATIO = 0.5l;
static constexpr auto DEFAULT_PRIMARY_INDEX_CACHE_POLICY = "SLRU";
static constexpr auto DEFAULT_PRIMARY_INDEX_CACHE_MAX_SIZE = 5_GiB;
static constexpr auto DEFAULT_PRIMARY_INDEX_CACHE_SIZE_RATIO = 0.5l;
static constexpr auto DEFAULT_STATISTICS_CACHE_POLICY = "SLRU";
static constexpr auto DEFAULT_STATISTICS_CACHE_MAX_SIZE = 1_GiB;
static constexpr auto DEFAULT_STATISTICS_CACHE_SIZE_RATIO = 0.5l;
static constexpr auto DEFAULT_INDEX_UNCOMPRESSED_CACHE_POLICY = "SLRU";
static constexpr auto DEFAULT_INDEX_UNCOMPRESSED_CACHE_MAX_SIZE = 0;
static constexpr auto DEFAULT_INDEX_UNCOMPRESSED_CACHE_SIZE_RATIO = 0.5;
static constexpr auto DEFAULT_INDEX_MARK_CACHE_POLICY = "SLRU";
static constexpr auto DEFAULT_INDEX_MARK_CACHE_MAX_SIZE = 5_GiB;
static constexpr auto DEFAULT_INDEX_MARK_CACHE_SIZE_RATIO = 0.3;
static constexpr auto DEFAULT_VECTOR_SIMILARITY_INDEX_CACHE_POLICY = "SLRU";
static constexpr auto DEFAULT_VECTOR_SIMILARITY_INDEX_CACHE_MAX_SIZE = 5_GiB;
static constexpr auto DEFAULT_VECTOR_SIMILARITY_INDEX_CACHE_SIZE_RATIO = 0.5;
static constexpr auto DEFAULT_VECTOR_SIMILARITY_INDEX_CACHE_MAX_ENTRIES = 10'000'000;
static constexpr auto DEFAULT_TEXT_INDEX_TOKENS_CACHE_POLICY = "SLRU";
static constexpr auto DEFAULT_TEXT_INDEX_TOKENS_CACHE_MAX_SIZE = 1_GiB;
static constexpr auto DEFAULT_TEXT_INDEX_TOKENS_CACHE_SIZE_RATIO = 0.5;
static constexpr auto DEFAULT_TEXT_INDEX_TOKENS_CACHE_MAX_ENTRIES = 1'000'000;
static constexpr auto DEFAULT_TEXT_INDEX_HEADER_CACHE_POLICY = "SLRU";
static constexpr auto DEFAULT_TEXT_INDEX_HEADER_CACHE_MAX_SIZE = 1_GiB;
static constexpr auto DEFAULT_TEXT_INDEX_HEADER_CACHE_SIZE_RATIO = 0.5;
static constexpr auto DEFAULT_TEXT_INDEX_HEADER_CACHE_MAX_ENTRIES = 100'000;
static constexpr auto DEFAULT_TEXT_INDEX_POSTINGS_CACHE_POLICY = "SLRU";
static constexpr auto DEFAULT_TEXT_INDEX_POSTINGS_CACHE_MAX_SIZE = 2_GiB;
static constexpr auto DEFAULT_TEXT_INDEX_POSTINGS_CACHE_SIZE_RATIO = 0.5;
static constexpr auto DEFAULT_TEXT_INDEX_POSTINGS_CACHE_MAX_ENTRIES = 1'000'000;
static constexpr auto DEFAULT_COLUMNS_CACHE_POLICY = "SLRU";
static constexpr auto DEFAULT_COLUMNS_CACHE_MAX_SIZE = 2_GiB;
static constexpr auto DEFAULT_COLUMNS_CACHE_SIZE_RATIO = 0.5l;
static constexpr auto DEFAULT_MMAP_CACHE_MAX_SIZE = 1_KiB; /// chosen by rolling dice
static constexpr auto DEFAULT_COMPILED_EXPRESSION_CACHE_MAX_SIZE = 128_MiB;
static constexpr auto DEFAULT_COMPILED_EXPRESSION_CACHE_MAX_ENTRIES = 10'000;
static constexpr auto DEFAULT_POINT_IN_POLYGON_CACHE_MAX_SIZE = 256_MiB;
static constexpr auto DEFAULT_ICEBERG_METADATA_CACHE_POLICY = "SLRU";
static constexpr auto DEFAULT_ICEBERG_METADATA_CACHE_MAX_SIZE = 128_MiB;
static constexpr auto DEFAULT_ICEBERG_METADATA_CACHE_SIZE_RATIO = 0.5;
static constexpr auto DEFAULT_ICEBERG_METADATA_CACHE_MAX_ENTRIES = 1000;
static constexpr auto DEFAULT_PAIMON_METADATA_CACHE_POLICY = "SLRU";
static constexpr auto DEFAULT_PAIMON_METADATA_CACHE_MAX_SIZE = 1_GiB;
static constexpr auto DEFAULT_PAIMON_METADATA_CACHE_SIZE_RATIO = 0.5;
static constexpr auto DEFAULT_PAIMON_METADATA_CACHE_MAX_ENTRIES = 1000;
static constexpr auto DEFAULT_DELTA_LAKE_METADATA_CACHE_POLICY = "SLRU";
static constexpr auto DEFAULT_DELTA_LAKE_METADATA_CACHE_MAX_SIZE = 128_MiB;
static constexpr auto DEFAULT_DELTA_LAKE_METADATA_CACHE_SIZE_RATIO = 0.5;
static constexpr auto DEFAULT_DELTA_LAKE_METADATA_CACHE_MAX_ENTRIES = 1000;
static constexpr auto DEFAULT_PARQUET_METADATA_CACHE_POLICY = "SLRU";
static constexpr auto DEFAULT_PARQUET_METADATA_CACHE_MAX_SIZE = 512_MiB;
static constexpr auto DEFAULT_PARQUET_METADATA_CACHE_SIZE_RATIO = 0.5;
static constexpr auto DEFAULT_PARQUET_METADATA_CACHE_MAX_ENTRIES = 5000;
static constexpr auto DEFAULT_VORTEX_METADATA_CACHE_MAX_SIZE = 512_MiB;
static constexpr auto DEFAULT_VORTEX_METADATA_CACHE_MAX_ENTRIES = 5000;
static constexpr auto DEFAULT_QUERY_CONDITION_CACHE_POLICY = "SLRU";
static constexpr auto DEFAULT_QUERY_CONDITION_CACHE_MAX_SIZE = 100_MiB;
static constexpr auto DEFAULT_QUERY_CONDITION_CACHE_SIZE_RATIO = 0.5l;
static constexpr auto DEFAULT_AI_CALL_RESULT_CACHE_MAX_SIZE = 64_MiB;
static constexpr auto DEFAULT_AI_CALL_RESULT_CACHE_TTL = 0;
static constexpr auto DEFAULT_ENCRYPTION_HEADER_CACHE_POLICY = "SLRU";
static constexpr auto DEFAULT_ENCRYPTION_HEADER_CACHE_MAX_SIZE = 50_MiB;
static constexpr auto DEFAULT_ENCRYPTION_HEADER_CACHE_SIZE_RATIO = 0.5l;
static constexpr auto DEFAULT_QUERY_RESULT_CACHE_MAX_SIZE = 1_GiB;
static constexpr auto DEFAULT_QUERY_RESULT_CACHE_MAX_ENTRIES = 1024uz;
static constexpr auto DEFAULT_QUERY_RESULT_CACHE_MAX_ENTRY_SIZE_IN_BYTES = 1_MiB;
static constexpr auto DEFAULT_QUERY_RESULT_CACHE_MAX_ENTRY_SIZE_IN_ROWS = 30'000'000uz;
static constexpr auto DEFAULT_PAGE_CACHE_POLICY = "SLRU";
static constexpr auto DEFAULT_PAGE_CACHE_SIZE_RATIO = 0.5l;
static constexpr auto DEFAULT_PAGE_CACHE_MIN_SIZE = 100_MiB;
/// It's ok that max < min. Max takes precedence, i.e. max = 0 disables the cache even if min > 0.
static constexpr auto DEFAULT_PAGE_CACHE_MAX_SIZE = 0_MiB;

static constexpr auto QUERY_PROFILER_DEFAULT_SAMPLE_RATE_NS = 1000000000;

static constexpr auto DEFAULT_REMOVE_SHARED_RECURSIVE_FILE_LIMIT = 1000uz;

static constexpr auto DEFAULT_NATIVE_BINARY_MAX_NUM_COLUMNS = 1'000'000uz;

/// The row count of a block is read from the wire before the block data, and the bulk
/// deserialization resizes the column to it before reading, so a block header declaring a huge row
/// count allocates that much from a payload that may be a few bytes. A block of a billion rows is
/// already two orders of magnitude larger than anything ClickHouse produces.
///
/// Not `uz`: the value does not fit into `size_t` on 32-bit platforms, and it is compared against
/// a row count read from the wire as `UInt64`.
static constexpr auto DEFAULT_NATIVE_BINARY_MAX_NUM_ROWS = 1'000'000'000ULL;

static constexpr UInt64 MAX_SCHEMA_REGISTRY_TIMEOUT_SECONDS = 599;
static constexpr UInt64 MAX_SCHEMA_REGISTRY_RETRIES = 20;
static constexpr UInt64 MAX_SCHEMA_REGISTRY_INITIAL_BACKOFF_MS = 60000;

}
