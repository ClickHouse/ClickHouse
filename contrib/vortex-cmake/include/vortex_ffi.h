#pragma once

#include <stddef.h>
#include <stdint.h>

/// C bindings for reading and writing Vortex files, implemented in Rust on top of the `vortex`
/// crate. The scan exports into ClickHouse column buffers. Schema exchange and the writer use
/// the Arrow C Data Interface. IO is delegated back through callbacks.
///
/// THIS FILE IS GENERATED FROM `src` BY `build.rs`. DO NOT EDIT IT BY HAND: change the Rust
/// side, including its doc comments, and regenerate with
/// `VORTEX_FFI_HEADER_UPDATE=1 cargo check -p _ch_rust_vortex`.
///
/// Ownership:
///   - an Arrow struct passed into a function is consumed by it;
///   - an Arrow struct written to an out-parameter belongs to the caller, who has to call its
///     `release` - importing it with `arrow::ImportRecordBatch` or `arrow::ImportSchema` does that;
///   - a delivered split and its views are borrowed until `on_chunk` returns;
///   - an error message has to be freed with `vortex_ffi_free_string`.
///
/// Every `vortex_ffi_expr_*` builder returns nullptr for input it cannot use, borrows rather than
/// consumes its arguments, and returns a handle that has to be freed with `vortex_ffi_expr_free`.
///
/// Nothing here owns a thread. An `FFI_VortexRuntime` is two queues of pending work plus a way to
/// report that something became runnable; the caller decides who runs it, when, and on how many
/// threads, and may send the two queues to different thread pools. Without a notification callback
/// the runtime only advances on the thread already inside a call, which is enough for opening a
/// file and for writing one. A scan does not wait to be asked: it pushes its results to callbacks.

/// The Arrow C Data Interface definitions, see
/// https://arrow.apache.org/docs/format/CDataInterface.html
/// They are compatible with the ones in `arrow/c/abi.h`.
#ifndef ARROW_C_DATA_INTERFACE
#define ARROW_C_DATA_INTERFACE

#define ARROW_FLAG_DICTIONARY_ORDERED 1
#define ARROW_FLAG_NULLABLE 2
#define ARROW_FLAG_MAP_KEYS_SORTED 4

struct ArrowSchema
{
    const char * format;
    const char * name;
    const char * metadata;
    int64_t flags;
    int64_t n_children;
    struct ArrowSchema ** children;
    struct ArrowSchema * dictionary;
    void (*release)(struct ArrowSchema *);
    void * private_data;
};

struct ArrowArray
{
    int64_t length;
    int64_t null_count;
    int64_t offset;
    int64_t n_buffers;
    int64_t n_children;
    const void ** buffers;
    struct ArrowArray ** children;
    struct ArrowArray * dictionary;
    void (*release)(struct ArrowArray *);
    void * private_data;
};

#endif // ARROW_C_DATA_INTERFACE

struct FFI_VortexColumn;
struct FFI_VortexSplit;


/// The type of a literal. It has to be exactly the type of the file column it is compared with:
/// Vortex requires both sides of a comparison to have the same type.
enum class FFI_VortexPrimitiveType : int32_t
{
    I8 = 0,
    I16 = 1,
    I32 = 2,
    I64 = 3,
    U8 = 4,
    U16 = 5,
    U32 = 6,
    U64 = 7,
    F32 = 8,
    F64 = 9,
};

/// The unit of a temporal literal; the values mirror the discriminants of the Vortex `TimeUnit`.
enum class FFI_VortexTimeUnit : int32_t
{
    Nanoseconds = 0,
    Microseconds = 1,
    Milliseconds = 2,
    Seconds = 3,
    Days = 4,
};

/// The operator of `vortex_ffi_expr_compare`.
enum class FFI_VortexComparisonOperator : int32_t
{
    Eq = 0,
    NotEq = 1,
    Lt = 2,
    Lte = 3,
    Gt = 4,
    Gte = 5,
};

/// The queue a task waits in.
enum class FFI_VortexTaskQueue
{
    /// Decoding, filtering and exporting columns: work that needs a core.
    CPU = 0,
    /// Work that calls the read callback and blocks until it returns.
    IO = 1,
};

/// The preset of the BtrBlocks compressor.
enum class FFI_VortexCompression : int32_t
{
    /// The default schemes, which are fast to write and to decode.
    Default = 0,
    /// Also Zstd for strings and binary and Pco for numbers. The files are smaller, and slower to
    /// write and to decode.
    Compact = 1,
};

struct FFI_VortexExpression;

/// The parsed footer of a file. The readers opened with it share it, also on several threads.
struct FFI_VortexFooter;

struct FFI_VortexReader;

struct FFI_VortexRuntime;

struct FFI_VortexScan;

struct FFI_VortexWriter;

/// A borrowed row range and the dimensions needed to allocate its ClickHouse buffers.
struct FFI_VortexColumnView
{
    const FFI_VortexColumn *column;
    size_t offset;
    size_t rows;
    size_t value_bytes;
    size_t num_children;
    /// The ClickHouse type of the values that `vortex_ffi_column_write` writes, or null if the
    /// column writes no values. A timestamp type has no time zone.
    const char *clickhouse_type;
};

/// Returns the current value of a dynamic comparison as a new literal, which the library frees, or
/// null while there is none. Called from the threads that run the scan, concurrently.
using FFI_VortexDynamicValueCallback = FFI_VortexExpression*(*)(void *context);

/// Frees the context of a dynamic comparison.
using FFI_VortexDynamicReleaseCallback = void(*)(void *context);

/// Reports that a task of this queue became runnable. It must not call back into the library:
/// schedule `vortex_ffi_runtime_run` somewhere and return. Can be called on any thread, and
/// synchronously from inside any call that woke a task.
/// Optional: a null callback gives a runtime that only advances inside FFI calls. The `Option` is
/// part of the alias so that the generated header sees a plain, nullable function pointer.
using FFI_VortexTaskReadyCallback = void(*)(void *context, FFI_VortexTaskQueue queue);

/// Reads `length` bytes at `offset` into `out`. Returns zero on success. Called from the threads
/// that run the IO queue, concurrently when `io_concurrency` is greater than 1.
using FFI_VortexReadCallback = int32_t(*)(void *context, uint64_t offset, uint64_t length, uint8_t *out);

/// Zero-initialize for one read at a time and no merging.
struct FFI_VortexReaderOptions
{
    /// How many reads may be outstanding, 0 and 1 both meaning one. Above that the read callback
    /// has to tolerate being on several threads at once.
    uint32_t io_concurrency;
    /// Two segment reads are merged into one call when no more than `coalesce_max_gap_bytes`
    /// separate them and the result stays under `coalesce_max_read_bytes`. Both zero disables
    /// merging.
    uint64_t coalesce_max_gap_bytes;
    uint64_t coalesce_max_read_bytes;
    /// The footer of this file from `vortex_ffi_reader_footer`, or null. With a footer the open reads
    /// nothing.
    const FFI_VortexFooter *footer;
};

/// Nothing here is required: zero-initialize to read every row of every column.
struct FFI_VortexScanOptions
{
    /// The top-level columns to read, in this order. Null means all of them.
    const char *const *columns;
    uint64_t num_columns;
    /// Only the rows matching it are returned. A split that the filter rules out produces no rows
    /// at all, while inside a split the filter drives row selection and lazy materialization, so a
    /// row that does not match it can still be decoded. Null means no filter.
    const FFI_VortexExpression *filter;
    /// The row range `[row_range_begin, row_range_end)`. Both zero means the whole file.
    uint64_t row_range_begin;
    uint64_t row_range_end;
    const uint64_t *row_selection_begin;
    /// Zero means the whole file.
    uint64_t row_selection_len;
    /// Prepends a non-nullable `UInt64` column with the index of each row in the file. It is named
    /// `_row_index`, with as many more leading underscores as it takes not to collide with a
    /// projected column, so a file that has a column of that name can still be read with it.
    bool row_index_column;
    /// The number of splits that may be in flight at once: being read, being decoded, or already
    /// handed over and not yet released. 0 selects the default. This is what keeps the scan from
    /// running ahead of the caller; the reads underneath are bounded separately by
    /// `io_concurrency` and `coalesce_max_read_bytes`.
    uint32_t max_splits_in_flight;
    /// Whether a split the filter emptied is still handed to `on_chunk` as a null pointer. It only
    /// tells the caller that the file order moved on, so a caller that does not restore the file
    /// order has nothing to do with it - and on a selective scan almost every split is empty, so
    /// reporting them costs far more than the rows do.
    bool report_empty_splits;
    /// Divides the file into buckets of `bucket_rows` rows (the last one can be shorter): bucket
    /// `i` has the rows `[i * bucket_rows, (i + 1) * bucket_rows)`. The scan reads only the rows of
    /// `buckets`, and `on_chunk` gets the rows of each split, which can have rows of more than one
    /// bucket. Zero means no buckets. Cannot be combined with a row range or a row selection.
    uint64_t bucket_rows;
    /// The buckets to read, sorted and unique. Null reads all buckets.
    const uint64_t *buckets;
    uint64_t num_buckets;
};

/// The callbacks a scan reports to. Both run on the caller's own threads, possibly several at a
/// time. The chunk callback can read its column exporters. Neither callback may call scan or
/// runtime functions. Chunks can arrive before `vortex_ffi_scan_create` returns the scan handle,
/// so the chunk callback stops the scan by returning nonzero. The finish callback runs
/// inside the scan's own driver task, which `vortex_ffi_scan_cancel` would drop from under itself.
/// `vortex_ffi_scan_cancel` and `vortex_ffi_scan_release` are for the other threads of the caller.
struct FFI_VortexScanCallbacks
{
    void *context;
    /// Delivers a decoded split, borrowed until the callback returns. The callback reads it in
    /// blocks with `vortex_ffi_split_next`. With buckets (`FFI_VortexScanOptions::bucket_rows`),
    /// the rows of the split are in the rows `[row_begin, row_end)` of the file; without them both
    /// are zero.
    /// With `report_empty_splits`, a null pointer reports an empty split so the caller can restore
    /// file order. A nonzero return stops the scan and reports an error through `on_finish`.
    int32_t (*on_chunk)(void *context, FFI_VortexSplit *split, uint64_t split_index, uint64_t row_begin, uint64_t row_end);
    /// Reports the end of the scan, exactly once: null if every split was delivered, otherwise
    /// a message that is only valid for the duration of the call. Every other outcome - a failed
    /// split, a non-zero return from `on_chunk`, a panic in the driver - is reported here; the one
    /// scan that reports nothing is one the caller cancelled, and a `vortex_ffi_scan_cancel` from
    /// another thread can land at any point, so a cancelling caller must not wait for this. After a
    /// failure a split task already in flight can still reach `on_chunk`, so the context has to
    /// outlive the caller's last pass over the queues.
    void (*on_finish)(void *context, const char *error);
};

/// The counters of a scan.
struct FFI_VortexScanUsage
{
    /// The statistics of the file ruled out all its rows, so the scan had no splits.
    bool file_pruned;
    /// The splits without rows.
    uint64_t empty_splits;
    /// The empty splits that the statistics of the zones ruled out.
    uint64_t pruned_splits;
    /// The bytes of the segments the scan used, without the gaps between merged reads.
    uint64_t used_bytes;
};

/// Consumes `length` bytes of the file being written. Returns zero on success.
using FFI_VortexWriteCallback = int32_t(*)(void *context, const uint8_t *data, uint64_t length);

/// The preset of one column.
struct FFI_VortexColumnCompression
{
    /// The index of the column in the schema.
    uint64_t column;
    FFI_VortexCompression compression;
};

/// Zero-initialize for the defaults.
struct FFI_VortexWriterOptions
{
    /// The preset of the columns that `column_compressions` does not name.
    FFI_VortexCompression compression;
    /// Borrowed during the creation of the writer.
    const FFI_VortexColumnCompression *column_compressions;
    uint64_t num_column_compressions;
};

extern "C" {

/// Frees a string returned by this library, such as an error message.
void vortex_ffi_free_string(char *string);

const char *vortex_ffi_version();

/// Takes the next block of up to `max_rows` rows and sets `last` when no rows are left. The view
/// and its children are valid until `on_chunk` returns, or for a split of
/// `vortex_ffi_reader_min_max`, until it is freed.
///
/// # Safety
/// `split` must be the split of the current `on_chunk` call or a live one of
/// `vortex_ffi_reader_min_max`, `max_rows` must be positive, and `last` must be writable.
FFI_VortexColumnView vortex_ffi_split_next(FFI_VortexSplit *split, size_t max_rows, bool *last);

/// Frees a split of `vortex_ffi_reader_min_max`. The split of an `on_chunk` call is the scan's.
void vortex_ffi_split_free(FFI_VortexSplit *split);

/// Returns a child view covering the parent rows or their list elements.
///
/// # Safety
/// `view` must be an unmodified view of a live split and `index` must be below `num_children`.
FFI_VortexColumnView vortex_ffi_column_child(FFI_VortexColumnView view, size_t index);

/// Fills the host column's value storage, end offsets and byte null map.
///
/// # Safety
/// `view` must be an unmodified view of a live split. Each output buffer
/// must be disjoint, aligned and writable for its given length. Empty buffers may be null.
/// A non-null `error` must point to a writable error pointer.
int32_t vortex_ffi_column_write(FFI_VortexColumnView view,
                                uint8_t *values,
                                size_t value_bytes,
                                uint64_t *offsets,
                                size_t num_offsets,
                                uint8_t *nulls,
                                size_t num_nulls,
                                char **error);

/// Creates an expression referencing the top-level column `name`.
FFI_VortexExpression *vortex_ffi_expr_column(const char *name, char **error);

/// Creates a signed integer literal of the given type. Returns null if the value does not fit.
FFI_VortexExpression *vortex_ffi_expr_literal_int(FFI_VortexPrimitiveType ptype, int64_t value, char **error);

/// Creates an unsigned integer literal of the given type. Returns null if the value does not fit.
FFI_VortexExpression *vortex_ffi_expr_literal_uint(FFI_VortexPrimitiveType ptype, uint64_t value, char **error);

/// Creates a floating-point literal of the given type. An `F32` value has to be exactly
/// representable as `f32`; a rounded bound would change which rows the comparison matches.
FFI_VortexExpression *vortex_ffi_expr_literal_float(FFI_VortexPrimitiveType ptype, double value, char **error);

/// Creates a boolean literal.
FFI_VortexExpression *vortex_ffi_expr_literal_bool(bool value, char **error);

/// Creates a string literal. `is_utf8` selects a `Utf8` literal, whose bytes have to be valid
/// UTF-8, or a `Binary` one. A null `data` is only accepted for length 0.
FFI_VortexExpression *vortex_ffi_expr_literal_string(const uint8_t *data, uint64_t length, bool is_utf8, char **error);

/// Creates a `vortex.date` literal: days or milliseconds since the Unix epoch. The only units a
/// date supports are `Days`, whose value has to fit `i32`, and `Milliseconds`. Returns null
/// otherwise.
FFI_VortexExpression *vortex_ffi_expr_literal_date(FFI_VortexTimeUnit unit, int64_t value, char **error);

/// Creates a `vortex.timestamp` literal: ticks of `unit` since the Unix epoch, with `timezone`
/// naming the zone or null for a zone-less timestamp. `Days` is not a timestamp unit. The unit and
/// the zone have to be exactly the file column's: Vortex only compares timestamps whose metadata
/// is identical.
FFI_VortexExpression *vortex_ffi_expr_literal_timestamp(FFI_VortexTimeUnit unit, const char *timezone, int64_t value, char **error);

/// Creates a comparison `lhs op rhs`. A comparison with a null value yields null, which the scan
/// treats as a row that does not match.
FFI_VortexExpression *vortex_ffi_expr_compare(FFI_VortexComparisonOperator comparison,
                                              const FFI_VortexExpression *lhs,
                                              const FFI_VortexExpression *rhs,
                                              char **error);

/// Creates `lhs op value` for a value that changes while the scan runs, such as the threshold of an
/// `ORDER BY ... LIMIT`. The scan asks `value` for it each time it evaluates the comparison, for the
/// statistics zones it prunes as well as for the rows it filters, and keeps every row while there
/// is none. `prototype` is a literal of the type of the values. Takes over `context`, also on
/// failure, and calls `release` once the last copy of the expression is gone, which can be after
/// the scans that were given it are freed.
FFI_VortexExpression *vortex_ffi_expr_dynamic_compare(FFI_VortexComparisonOperator comparison,
                                                      const FFI_VortexExpression *lhs,
                                                      const FFI_VortexExpression *prototype,
                                                      FFI_VortexDynamicValueCallback value,
                                                      FFI_VortexDynamicReleaseCallback release,
                                                      void *context,
                                                      char **error);

/// Creates a Kleene, three-valued AND of two boolean expressions.
FFI_VortexExpression *vortex_ffi_expr_and(const FFI_VortexExpression *lhs, const FFI_VortexExpression *rhs, char **error);

/// Creates a Kleene, three-valued OR of two boolean expressions.
FFI_VortexExpression *vortex_ffi_expr_or(const FFI_VortexExpression *lhs, const FFI_VortexExpression *rhs, char **error);

/// Creates a logical NOT of a boolean expression. NOT of a null is null.
FFI_VortexExpression *vortex_ffi_expr_not(const FFI_VortexExpression *child, char **error);

/// Creates an expression that is true for the rows where the child expression is null.
FFI_VortexExpression *vortex_ffi_expr_is_null(const FFI_VortexExpression *child, char **error);

/// Renders the expression the way the library prints it, for logs and error messages. The string
/// has to be freed with `vortex_ffi_free_string`.
char *vortex_ffi_expr_display(const FFI_VortexExpression *expr);

/// Frees an expression handle.
void vortex_ffi_expr_free(FFI_VortexExpression *expr);

/// Creates a runtime. A null `notify`, together with `context`, gives one that only advances
/// inside FFI calls. It has to outlive every reader, scan and writer created on it.
FFI_VortexRuntime *vortex_ffi_runtime_new(void *context, FFI_VortexTaskReadyCallback notify);

/// Runs up to `max_tasks` runnable tasks of the queue, 0 meaning no limit, and returns how many
/// were run. Returns -1 if a panic was caught; no panic ever crosses the boundary.
///
/// Any number of threads may run the same queue at once. A task may queue further tasks, on either
/// queue, which is reported through the notification callback.
int64_t vortex_ffi_runtime_run(const FFI_VortexRuntime *runtime, FFI_VortexTaskQueue queue, uint32_t max_tasks, char **error);

/// Returns the number of tasks waiting in the given queue. Safe to call from any thread.
uint64_t vortex_ffi_runtime_pending(const FFI_VortexRuntime *runtime, FFI_VortexTaskQueue queue);

/// Frees the runtime. Everything created on it has to be freed first, and no thread may be inside
/// `vortex_ffi_runtime_run` on it.
void vortex_ffi_runtime_free(FFI_VortexRuntime *runtime);

/// Opens a file for reading. It is accessed through `read` with the given `context`; `file_size`
/// has to be the exact size of the file, and `options` may be null. Reading the footer happens on
/// the calling thread, so the runtime does not have to be driven yet. Returns null on failure.
FFI_VortexReader *vortex_ffi_reader_open(const FFI_VortexRuntime *runtime,
                                         void *context,
                                         FFI_VortexReadCallback read,
                                         uint64_t file_size,
                                         const FFI_VortexReaderOptions *options,
                                         char **error);

/// Returns the total number of rows in the file.
uint64_t vortex_ffi_reader_row_count(const FFI_VortexReader *reader);

/// Returns the footer of the file for `FFI_VortexReaderOptions::footer`, to free with
/// `vortex_ffi_footer_free`. It outlives the reader. Null for a reader opened with a footer, and for
/// a file that the first read of the open brings whole, which a footer does not open faster.
FFI_VortexFooter *vortex_ffi_reader_footer(const FFI_VortexReader *reader);

/// An estimate of the memory that the footer keeps, in bytes. Readers add to the footer the layouts
/// they build, so the estimate counts the layouts of every column.
uint64_t vortex_ffi_footer_memory_estimate(const FFI_VortexFooter *footer);

/// Frees a footer returned by `vortex_ffi_reader_footer`. Null is allowed.
void vortex_ffi_footer_free(FFI_VortexFooter *footer);

/// Exports the file schema into `out_schema`, which the caller then owns and has to release.
/// Returns zero on success.
int32_t vortex_ffi_reader_schema(const FFI_VortexReader *reader, ArrowSchema *out_schema, char **error);

/// Builds a split from the statistics in the file footer, without reading any data. Its rows are
/// the minimum and the maximum of each of the given top-level columns and, if a column has nulls, a
/// row with a null in such columns and the minimum in the others: each column has the minimum, the
/// maximum and the nulls of the file. The bounds of floats skip NaN. Returns null without an error
/// if the footer lacks the exact minimum and maximum of a column, or the exact null count of a
/// nullable one. The caller reads the split with `vortex_ffi_split_next` and frees it with
/// `vortex_ffi_split_free`.
FFI_VortexSplit *vortex_ffi_reader_min_max(const FFI_VortexReader *reader, const char *const *columns, uint64_t num_columns, char **error);

/// Frees the reader. Every scan created on it has to be freed first.
void vortex_ffi_reader_free(FFI_VortexReader *reader);

/// Creates a scan and starts it. Optimizing the expression and computing the splits happens here,
/// on the calling thread; from then on the scan is a driver task that spawns one task per split, as
/// far ahead as the `max_splits_in_flight` permits allow. A split task reads and decodes its data,
/// then lends it to `on_chunk` on the same thread. The permit it took is only returned when the
/// caller releases it with `vortex_ffi_scan_release` - so the caller sets the pace.
///
/// A split that matched no rows returns its own permit, as there is nothing for the caller to
/// release. The driver joins finished tasks even while it is waiting for a permit: with every
/// permit held by the caller, a split that failed would otherwise never be noticed, having
/// delivered nothing.
///
/// The reader and the callbacks' context both have to outlive the scan. `filter` is borrowed, not
/// consumed. Only one scan of a reader may be alive at a time - everything that bounds the reads,
/// `io_concurrency` above all, is set up per scan - so this fails while another scan of the same
/// reader has not been freed. Returns null on failure.
FFI_VortexScan *vortex_ffi_scan_create(const FFI_VortexReader *reader,
                                       const FFI_VortexScanOptions *options,
                                       const FFI_VortexScanCallbacks *callbacks,
                                       char **error);

/// Exports the schema of the scan's chunks into `out_schema`, which the caller then owns and has
/// to release. Returns zero on success.
int32_t vortex_ffi_scan_schema(const FFI_VortexScan *scan, ArrowSchema *out_schema, char **error);

/// Returns the counters of the scan. They are final when the queues are no longer driven.
FFI_VortexScanUsage vortex_ffi_scan_usage(const FFI_VortexScan *scan);

/// Returns the capacity taken by `count` chunks the caller has finished with, letting the scan
/// read that many splits further ahead. Safe from any thread and a no-op once the scan has ended.
/// Must not be called from inside `on_chunk`.
void vortex_ffi_scan_release(const FFI_VortexScan *scan, uint64_t count);

/// Cancels the scan; safe from any thread. Pending tasks are dropped and no callback happens after
/// this returns, except from a task that was already running - so stop driving the queues before
/// releasing the callbacks' context.
void vortex_ffi_scan_cancel(const FFI_VortexScan *scan);

/// Frees the scan. The queues must no longer be driven: no task of it may still be running.
void vortex_ffi_scan_free(FFI_VortexScan *scan);

/// Creates a writer for a file with the given schema, which it consumes. The bytes are sent to
/// `write` with the given `context`, always on the thread inside `vortex_ffi_writer_write` or
/// `vortex_ffi_writer_finish`; `options` may be null. Returns null on failure.
///
/// The chunks are compressed by tasks in the CPU queue of `runtime`, several at a time, and the
/// threads that run the queue share the work with the thread inside the call. The file is the same
/// byte for byte, whichever threads run the tasks: the segments are written in the order of the
/// chunks. A null `runtime` gives the writer one of its own, without a notification callback, so
/// all of the work is done inside the calls and writing needs no threads from the caller.
FFI_VortexWriter *vortex_ffi_writer_create(const FFI_VortexRuntime *runtime,
                                           void *context,
                                           FFI_VortexWriteCallback write,
                                           ArrowSchema *schema,
                                           const FFI_VortexWriterOptions *options,
                                           char **error);

/// Appends one record batch, which it consumes, in the schema the writer was created with.
/// Returns zero on success.
int32_t vortex_ffi_writer_write(FFI_VortexWriter *writer, ArrowArray *array, ArrowSchema *schema, char **error);

/// Flushes the remaining data and writes the file footer. Must be called exactly once, before
/// freeing the writer. Returns zero on success.
int32_t vortex_ffi_writer_finish(FFI_VortexWriter *writer, char **error);

/// Frees the writer. Without a preceding `vortex_ffi_writer_finish` the file is left incomplete.
void vortex_ffi_writer_free(FFI_VortexWriter *writer);

}  // extern "C"
