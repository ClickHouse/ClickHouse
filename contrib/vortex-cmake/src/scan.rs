//! Opening a file through the caller's read callback, and scanning it: a scan pushes its splits to the
//! caller's callbacks.

use std::any::Any;
use std::ffi::{c_char, c_void, CStr, CString};
use std::ops::Range;
use std::panic::AssertUnwindSafe;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::ffi::FFI_ArrowSchema;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use futures::future::BoxFuture;
use futures::{FutureExt, StreamExt};
use vortex::array::arrays::StructArray;
use vortex::array::buffer::BufferHandle;
use vortex::array::builders::builder_with_capacity_in;
use vortex::array::memory::BufferAllocatorRef;
use vortex::array::scalar::Scalar;
use vortex::array::{ArrayRef, IntoArray, VortexSessionExecute};
use vortex::arrow::ArrowSessionExt;
use vortex::buffer::{Alignment, Buffer, ByteBufferMut};
use vortex::dtype::{FieldName, FieldPath, Nullability};
use vortex::error::{vortex_bail, vortex_err, VortexResult};
use vortex::expr::stats::{Precision, Stat};
use vortex::expr::{merge, pack, root, select, Expression};
use vortex::file::{Footer, OpenOptionsSessionExt, VortexFile, EOF_SIZE, MAX_POSTSCRIPT_SIZE};
use vortex::io::runtime::{Handle, Task};
use vortex::io::{CoalesceConfig, VortexReadAt};
use vortex::layout::layouts::row_idx::row_idx;
use vortex::layout::scan::metrics::ScanUsage;
use vortex::layout::scan::repeated_scan::RepeatedScan;
use vortex::scan::selection::Selection;
use vortex::scan::strict_sorted_buffer::StrictSortedBuffer;
use vortex::session::VortexSession;

use crate::exporter::{FFI_VortexColumn, FFI_VortexSplit};
use crate::expr::FFI_VortexExpression;
use crate::runtime::{DropDeferredOnExit, FFI_VortexRuntime, HostRuntime};
use crate::session::shared_session;
use crate::{ffi_wrap, panic_message};

/// Reads `length` bytes at `offset` into `out`. Returns zero on success. Called from the threads
/// that run the IO queue, concurrently when `io_concurrency` is greater than 1.
pub type FFI_VortexReadCallback =
    unsafe extern "C" fn(context: *mut c_void, offset: u64, length: u64, out: *mut u8) -> i32;

pub struct FFI_VortexReader {
    session: VortexSession,
    runtime: Arc<HostRuntime>,
    file: VortexFile,
    file_size: u64,
    /// The bytes that the open read, none with a footer.
    footer_read_bytes: u64,
    schema: SchemaRef,
    /// Taken while a scan of this reader is alive. Sibling scans would share the read callback's
    /// context and would each get the reader's whole `io_concurrency`, so a reader that was
    /// downgraded to one read at a time would see several, which is exactly what it cannot take.
    scan_slot: Arc<AtomicBool>,
}

/// Holds the reader's scan slot until the scan that took it owns it.
struct ScanSlotGuard {
    slot: Arc<AtomicBool>,
    held: bool,
}

impl ScanSlotGuard {
    /// Takes the slot, or reports that a scan already has it.
    fn take(slot: &Arc<AtomicBool>) -> Result<Self, String> {
        if slot.swap(true, Ordering::AcqRel) {
            return Err("a scan of this Vortex reader is already alive".to_string());
        }
        Ok(Self {
            slot: slot.clone(),
            held: true,
        })
    }

    /// Passes the slot on to the scan, which gives it back when it is freed.
    fn into_slot(mut self) -> Arc<AtomicBool> {
        self.held = false;
        self.slot.clone()
    }
}

impl Drop for ScanSlotGuard {
    fn drop(&mut self) {
        if self.held {
            self.slot.store(false, Ordering::Release);
        }
    }
}

pub struct FFI_VortexScan {
    /// What every chunk of this scan is exported with: the file schema cut to the columns asked for.
    schema: SchemaRef,
    /// How much the scan is allowed to have in the air. One is claimed before a split is started
    /// and comes back when the caller is done with the chunk. Closing the channel calls the scan
    /// off entirely.
    permits: kanal::AsyncReceiver<()>,
    /// Starts the split tasks and announces the end. Dropping it takes them down with it.
    driver: Mutex<Option<Task<()>>>,
    /// The reader's scan slot, given back when this scan is freed.
    scan_slot: Arc<AtomicBool>,
}

impl Drop for FFI_VortexScan {
    fn drop(&mut self) {
        self.scan_slot.store(false, Ordering::Release);
    }
}

/// `VortexReadAt` on top of the caller's read callback. A read is queued as IO work, so it holds
/// whichever thread picked it up for as long as the callback takes, while decoding carries on.
#[derive(Clone)]
struct CallbackReader {
    context: usize,
    read: FFI_VortexReadCallback,
    size: u64,
    concurrency: usize,
    /// When to merge neighbouring segment reads into one call. `None` asks for one call apiece.
    coalesce: Option<CoalesceConfig>,
    handle: Handle,
    bytes_read: Arc<AtomicU64>,
}

impl VortexReadAt for CallbackReader {
    fn coalesce_config(&self) -> Option<CoalesceConfig> {
        self.coalesce
    }

    fn concurrency(&self) -> usize {
        self.concurrency
    }

    fn size(&self) -> BoxFuture<'static, VortexResult<u64>> {
        let size = self.size;
        async move { Ok(size) }.boxed()
    }

    fn read_at(
        &self,
        offset: u64,
        length: usize,
        alignment: Alignment,
    ) -> BoxFuture<'static, VortexResult<BufferHandle>> {
        let this = self.clone();
        self.handle
            .spawn_blocking(move || {
                if offset
                    .checked_add(length as u64)
                    .is_none_or(|end| end > this.size)
                {
                    return Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof).into());
                }
                // The callback either writes all `length` bytes or fails, so there is nothing to
                // gain from zeroing this first.
                let mut buffer = ByteBufferMut::with_capacity_aligned(length, alignment);
                let result = unsafe {
                    (this.read)(
                        this.context as *mut c_void,
                        offset,
                        length as u64,
                        buffer.spare_capacity_mut().as_mut_ptr().cast(),
                    )
                };
                if result != 0 {
                    return Err(vortex_err!("ClickHouse read callback failed"));
                }
                unsafe { buffer.set_len(length) };
                this.bytes_read.fetch_add(length as u64, Ordering::Relaxed);
                Ok(BufferHandle::new_host(buffer.freeze()))
            })
            .boxed()
    }
}

/// Zero-initialize for one read at a time and no merging.
#[repr(C)]
pub struct FFI_VortexReaderOptions {
    /// How many reads may be outstanding, 0 and 1 both meaning one. Above that the read callback
    /// has to tolerate being on several threads at once.
    pub io_concurrency: u32,
    /// Two segment reads are merged into one call when no more than `coalesce_max_gap_bytes`
    /// separate them and the result stays under `coalesce_max_read_bytes`. Both zero disables
    /// merging.
    pub coalesce_max_gap_bytes: u64,
    pub coalesce_max_read_bytes: u64,
    /// The footer of this file from `vortex_ffi_reader_footer`, or null. With a footer the open reads
    /// nothing.
    pub footer: *const FFI_VortexFooter,
}

/// The parsed footer of a file. The readers opened with it share it, also on several threads.
pub struct FFI_VortexFooter {
    footer: Footer,
    /// See `vortex_ffi_footer_memory_estimate`.
    memory_estimate: u64,
}

// Readers on several threads share a footer through a raw pointer, which the compiler does not check.
const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<FFI_VortexFooter>();
};

/// Opens a file for reading. It is accessed through `read` with the given `context`; `file_size`
/// has to be the exact size of the file, and `options` may be null. Reading the footer happens on
/// the calling thread, so the runtime does not have to be driven yet. Returns null on failure.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_reader_open(
    runtime: *const FFI_VortexRuntime,
    context: *mut c_void,
    read: FFI_VortexReadCallback,
    file_size: u64,
    options: *const FFI_VortexReaderOptions,
    error: *mut *mut c_char,
) -> *mut FFI_VortexReader {
    unsafe {
        ffi_wrap(error, std::ptr::null_mut(), || {
            let runtime = (*runtime).host();
            let mut concurrency = 1usize;
            let mut coalesce = None;
            let mut footer = None;
            if !options.is_null() {
                let options = &*options;
                concurrency = std::cmp::max(options.io_concurrency, 1) as usize;
                if options.coalesce_max_gap_bytes != 0 || options.coalesce_max_read_bytes != 0 {
                    coalesce = Some(CoalesceConfig::new(
                        options.coalesce_max_gap_bytes,
                        options.coalesce_max_read_bytes,
                    ));
                }
                if !options.footer.is_null() {
                    footer = Some((*options.footer).footer.clone());
                }
            }
            let session = shared_session();
            let bytes_read = Arc::new(AtomicU64::new(0));
            let source = CallbackReader {
                context: context as usize,
                read,
                size: file_size,
                concurrency,
                coalesce,
                handle: runtime.handle(),
                bytes_read: Arc::clone(&bytes_read),
            };
            let mut open_options = session.open_options().with_file_size(file_size);
            if let Some(footer) = footer {
                // Vortex checks that every segment of the footer lies within `file_size`.
                open_options = open_options.with_footer(footer);
            }
            let file = runtime
                .block_on(open_options.open_read(source))
                .map_err(|e| e.to_string())?;
            let schema = Arc::new(
                session
                    .arrow()
                    .to_arrow_schema(file.dtype())
                    .map_err(|e| e.to_string())?,
            );
            Ok(Box::into_raw(Box::new(FFI_VortexReader {
                session,
                runtime,
                file,
                file_size,
                footer_read_bytes: bytes_read.load(Ordering::Relaxed),
                schema,
                scan_slot: Arc::new(AtomicBool::new(false)),
            })))
        })
    }
}

/// Returns the total number of rows in the file.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_reader_row_count(reader: *const FFI_VortexReader) -> u64 {
    unsafe { (*reader).file.row_count() }
}

/// Returns the footer of the file for `FFI_VortexReaderOptions::footer`, to free with
/// `vortex_ffi_footer_free`. It outlives the reader. Null for a reader opened with a footer, and for
/// a file that the first read of the open brings whole, which a footer does not open faster.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_reader_footer(
    reader: *const FFI_VortexReader,
) -> *mut FFI_VortexFooter {
    let reader = unsafe { &*reader };
    if reader.file_size <= FIRST_READ_SIZE || reader.footer_read_bytes == 0 {
        return std::ptr::null_mut();
    }
    let footer = reader.file.footer().clone();
    let memory_estimate =
        footer_memory_estimate(&footer, reader.file_size, reader.footer_read_bytes);
    Box::into_raw(Box::new(FFI_VortexFooter {
        footer,
        memory_estimate,
    }))
}

/// An estimate of the memory that the footer keeps, in bytes. Readers add to the footer the layouts
/// they build, so the estimate counts the layouts of every column.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_footer_memory_estimate(footer: *const FFI_VortexFooter) -> u64 {
    unsafe { (*footer).memory_estimate }
}

/// What Vortex reads from the end of a file to find its footer.
const FIRST_READ_SIZE: u64 = MAX_POSTSCRIPT_SIZE as u64 + EOF_SIZE as u64;

/// The footer keeps the serialized type and layout, and what it parses from them takes about twice
/// as much.
const SERIALIZED_FOOTER_COPIES: u64 = 3;

/// The entry of a segment in the segment map and the layouts over the segment once they are built.
const BYTES_PER_SEGMENT: u64 = 1536;

/// The state and the value of each statistics aggregate of a field.
const BYTES_PER_FIELD: u64 = 2048;

/// The footer itself and the root of its layout.
const FOOTER_BYTES: u64 = 16384;

fn footer_memory_estimate(footer: &Footer, file_size: u64, read_bytes: u64) -> u64 {
    // The serialized footer is what the open read, or the part of the first read after the last
    // segment if it came whole with it. A file can place its segments anywhere, so neither the file
    // size nor the end of the segments bounds it alone. The arithmetic saturates, because a panic
    // here aborts the host.
    let serialized = if read_bytes > FIRST_READ_SIZE.min(file_size) {
        read_bytes
    } else {
        file_size
            .saturating_sub(footer.segments_end().unwrap_or(0))
            .min(read_bytes)
    }
    .max(footer.approx_byte_size().unwrap_or(0) as u64);
    let segments = footer.segment_map().len() as u64;
    let fields = footer
        .statistics()
        .map_or(0, |statistics| statistics.aggregates().len()) as u64;
    SERIALIZED_FOOTER_COPIES
        .saturating_mul(serialized)
        .saturating_add(BYTES_PER_SEGMENT.saturating_mul(segments))
        .saturating_add(BYTES_PER_FIELD.saturating_mul(fields))
        .saturating_add(FOOTER_BYTES)
}

/// Frees a footer returned by `vortex_ffi_reader_footer`. Null is allowed.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_footer_free(footer: *mut FFI_VortexFooter) {
    if !footer.is_null() {
        let _drop_deferred = DropDeferredOnExit;
        unsafe { drop(Box::from_raw(footer)) };
    }
}

/// Exports the file schema into `out_schema`, which the caller then owns and has to release.
/// Returns zero on success.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_reader_schema(
    reader: *const FFI_VortexReader,
    out_schema: *mut FFI_ArrowSchema,
    error: *mut *mut c_char,
) -> i32 {
    unsafe {
        ffi_wrap(error, -1, || {
            let reader = &*reader;
            let ffi_schema =
                FFI_ArrowSchema::try_from(reader.schema.as_ref()).map_err(|e| e.to_string())?;
            std::ptr::write(out_schema, ffi_schema);
            Ok(0)
        })
    }
}

/// Builds a split from the statistics in the file footer, without reading any data. Its rows are
/// the minimum and the maximum of each of the given top-level columns and, if a column has nulls, a
/// row with a null in such columns and the minimum in the others: each column has the minimum, the
/// maximum and the nulls of the file. The bounds of floats skip NaN. Returns null without an error
/// if the footer lacks the exact minimum and maximum of a column, or the exact null count of a
/// nullable one. The caller reads the split with `vortex_ffi_split_next` and frees it with
/// `vortex_ffi_split_free`.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_reader_min_max(
    reader: *const FFI_VortexReader,
    columns: *const *const c_char,
    num_columns: u64,
    error: *mut *mut c_char,
) -> *mut FFI_VortexSplit {
    unsafe {
        ffi_wrap(error, std::ptr::null_mut(), || {
            let reader = &*reader;
            let columns = std::slice::from_raw_parts(columns, num_columns as usize)
                .iter()
                .map(|&column| CStr::from_ptr(column).to_str().map_err(|e| e.to_string()))
                .collect::<Result<Vec<_>, _>>()?;
            let mut ctx = reader.session.create_execution_ctx();
            let Some(rows) =
                min_max_rows(&reader.file, &columns, ctx.allocator()).map_err(|e| e.to_string())?
            else {
                return Ok(std::ptr::null_mut());
            };
            let dtype = rows.dtype().clone();
            let root =
                FFI_VortexColumn::batch(rows, &dtype, &mut ctx).map_err(|e| e.to_string())?;
            Ok(Box::into_raw(Box::new(FFI_VortexSplit::new(root))))
        })
    }
}

/// The rows of `vortex_ffi_reader_min_max`, or `None` if the statistics lack them.
fn min_max_rows(
    file: &VortexFile,
    columns: &[&str],
    allocator: &BufferAllocatorRef,
) -> VortexResult<Option<ArrayRef>> {
    let Some(statistics) = file.file_stats() else {
        return Ok(None);
    };
    let mut bounds = Vec::with_capacity(columns.len());
    for &name in columns {
        let Some((aggregates, dtype)) = statistics.get_by_path(&FieldPath::from_name(name)) else {
            return Ok(None);
        };
        let stats = aggregates.to_stats_set();
        let (Precision::Exact(min), Precision::Exact(max)) =
            (stats.get(Stat::Min), stats.get(Stat::Max))
        else {
            return Ok(None);
        };
        let has_nulls = match stats.get(Stat::NullCount) {
            _ if !dtype.is_nullable() => false,
            Precision::Exact(count) => u64::try_from(&count)? > 0,
            _ => return Ok(None),
        };
        bounds.push((name, dtype, min, max, has_nulls));
    }

    let null_row = bounds.iter().any(|(.., has_nulls)| *has_nulls);
    let mut fields = Vec::with_capacity(bounds.len());
    for (name, dtype, min, max, has_nulls) in bounds {
        let min = Scalar::try_new(dtype.clone(), Some(min))?;
        let mut builder = builder_with_capacity_in(dtype, 2 + usize::from(null_row), allocator);
        builder.append_scalar(&min)?;
        builder.append_scalar(&Scalar::try_new(dtype.clone(), Some(max))?)?;
        if has_nulls {
            builder.append_null();
        } else if null_row {
            builder.append_scalar(&min)?;
        }
        fields.push((name, builder.finish()));
    }
    Ok(Some(StructArray::from_fields(&fields)?.into_array()))
}

/// Frees the reader. Every scan created on it has to be freed first.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_reader_free(reader: *mut FFI_VortexReader) {
    if !reader.is_null() {
        let _drop_deferred = DropDeferredOnExit;
        unsafe { drop(Box::from_raw(reader)) };
    }
}

/// The name of the row index column: `_row_index`, prefixed with more underscores until no column
/// of `schema` has it. The reader in ClickHouse picks the same name by the same rule.
pub(crate) fn row_index_column_name(schema: &Schema) -> String {
    let mut name = String::from("_row_index");
    while schema.field_with_name(&name).is_ok() {
        name.insert(0, '_');
    }
    name
}

/// Nothing here is required: zero-initialize to read every row of every column.
#[repr(C)]
pub struct FFI_VortexScanOptions {
    /// The top-level columns to read, in this order. Null means all of them.
    pub columns: *const *const c_char,
    pub num_columns: u64,
    /// Only the rows matching it are returned. A split that the filter rules out produces no rows
    /// at all, while inside a split the filter drives row selection and lazy materialization, so a
    /// row that does not match it can still be decoded. Null means no filter.
    pub filter: *const FFI_VortexExpression,
    /// The row range `[row_range_begin, row_range_end)`. Both zero means the whole file.
    pub row_range_begin: u64,
    pub row_range_end: u64,

    pub row_selection_begin: *const u64,
    /// Zero means the whole file.
    pub row_selection_len: u64,

    /// Prepends a non-nullable `UInt64` column with the index of each row in the file. It is named
    /// `_row_index`, with as many more leading underscores as it takes not to collide with a
    /// projected column, so a file that has a column of that name can still be read with it.
    pub row_index_column: bool,

    /// The number of splits that may be in flight at once: being read, being decoded, or already
    /// handed over and not yet released. 0 selects the default. This is what keeps the scan from
    /// running ahead of the caller; the reads underneath are bounded separately by
    /// `io_concurrency` and `coalesce_max_read_bytes`.
    pub max_splits_in_flight: u32,

    /// Whether a split the filter emptied is still handed to `on_chunk` as a null pointer. It only
    /// tells the caller that the file order moved on, so a caller that does not restore the file
    /// order has nothing to do with it - and on a selective scan almost every split is empty, so
    /// reporting them costs far more than the rows do.
    pub report_empty_splits: bool,

    /// Divides the file into buckets of `bucket_rows` rows (the last one can be shorter): bucket
    /// `i` has the rows `[i * bucket_rows, (i + 1) * bucket_rows)`. The scan reads only the rows of
    /// `buckets`, and `on_chunk` gets the rows of each split, which can have rows of more than one
    /// bucket. Zero means no buckets. Cannot be combined with a row range or a row selection.
    pub bucket_rows: u64,
    /// The buckets to read, sorted and unique. Null reads all buckets.
    pub buckets: *const u64,
    pub num_buckets: u64,
}

/// What a scan skipped since the previous report.
#[repr(C)]
#[derive(Default)]
pub struct FFI_VortexScanUsage {
    /// 1 if the file statistics ruled out all rows, so the scan has no splits.
    pub pruned_files: u64,
    /// Splits without rows.
    pub empty_splits: u64,
    /// Splits that the zone statistics ruled out. They are also empty splits.
    pub pruned_splits: u64,
}

/// The callbacks a scan reports to. They run on the caller's own threads, possibly several at a
/// time. The chunk callback can read its column exporters. No callback may call scan or
/// runtime functions. Chunks can arrive before `vortex_ffi_scan_create` returns the scan handle,
/// so the chunk callback stops the scan by returning nonzero. The finish callback runs
/// inside the scan's own driver task, which `vortex_ffi_scan_cancel` would drop from under itself.
/// `vortex_ffi_scan_cancel` and `vortex_ffi_scan_release` are for the other threads of the caller.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct FFI_VortexScanCallbacks {
    pub context: *mut c_void,
    /// Delivers a decoded split, borrowed until the callback returns. The callback reads it in
    /// blocks with `vortex_ffi_split_next`. With buckets (`FFI_VortexScanOptions::bucket_rows`),
    /// the rows of the split are in the rows `[row_begin, row_end)` of the file; without them both
    /// are zero.
    /// With `report_empty_splits`, a null pointer reports an empty split so the caller can restore
    /// file order. A nonzero return stops the scan and reports an error through `on_finish`.
    pub on_chunk: unsafe extern "C" fn(
        context: *mut c_void,
        split: *mut FFI_VortexSplit,
        split_index: u64,
        row_begin: u64,
        row_end: u64,
    ) -> i32,
    /// Reports a pruned file inside `vortex_ffi_scan_create` and an empty split when its task ends,
    /// also without `report_empty_splits`.
    pub on_usage: unsafe extern "C" fn(context: *mut c_void, usage: FFI_VortexScanUsage),
    /// Reports the end of the scan, exactly once: null if every split was delivered, otherwise
    /// a message that is only valid for the duration of the call. Every other outcome - a failed
    /// split, a non-zero return from `on_chunk`, a panic in the driver - is reported here; the one
    /// scan that reports nothing is one the caller cancelled, and a `vortex_ffi_scan_cancel` from
    /// another thread can land at any point, so a cancelling caller must not wait for this. After a
    /// failure a split task already in flight can still reach `on_chunk`, so the context has to
    /// outlive the caller's last pass over the queues.
    pub on_finish: unsafe extern "C" fn(context: *mut c_void, error: *const c_char),
}

/// The callbacks as the tasks carry them: the pointer is kept as an integer so that the struct
/// stays `Send`. The caller guarantees the context outlives the scan.
#[derive(Clone, Copy)]
struct ScanCallbacks {
    context: usize,
    on_chunk: unsafe extern "C" fn(*mut c_void, *mut FFI_VortexSplit, u64, u64, u64) -> i32,
    on_usage: unsafe extern "C" fn(*mut c_void, FFI_VortexScanUsage),
    on_finish: unsafe extern "C" fn(*mut c_void, *const c_char),
    report_empty_splits: bool,
}

impl ScanCallbacks {
    fn deliver(
        &self,
        array: Option<FFI_VortexColumn>,
        split_index: u64,
        rows: Range<u64>,
    ) -> VortexResult<()> {
        let empty = array.is_none();
        if empty && !self.report_empty_splits {
            return Ok(());
        }
        let mut split = array.map(FFI_VortexSplit::new);
        let result = unsafe {
            (self.on_chunk)(
                self.context as *mut c_void,
                split
                    .as_mut()
                    .map_or(std::ptr::null_mut(), std::ptr::from_mut),
                split_index,
                rows.start,
                rows.end,
            )
        };
        if result != 0 {
            return Err(if empty {
                vortex_err!("ClickHouse rejected the empty split {split_index}")
            } else {
                vortex_err!("ClickHouse failed to convert split {split_index}")
            });
        }
        Ok(())
    }

    fn report_usage(&self, usage: FFI_VortexScanUsage) {
        unsafe { (self.on_usage)(self.context as *mut c_void, usage) };
    }

    fn finish(&self, error: Option<String>) {
        match error {
            None => unsafe { (self.on_finish)(self.context as *mut c_void, std::ptr::null()) },
            Some(message) => {
                let message = CString::new(message.replace('\0', " ")).unwrap_or_else(|_| {
                    CString::new("invalid error message").expect("valid literal")
                });
                unsafe { (self.on_finish)(self.context as *mut c_void, message.as_ptr()) };
            }
        }
    }
}

/// Reports what a scan skips as soon as it is known.
struct UsageReporter {
    callbacks: ScanCallbacks,
    usage: Arc<ScanUsage>,
    reported_pruned_splits: AtomicU64,
}

impl UsageReporter {
    fn new(callbacks: ScanCallbacks, usage: Arc<ScanUsage>) -> Self {
        Self {
            callbacks,
            usage,
            reported_pruned_splits: AtomicU64::new(0),
        }
    }

    fn file_pruned(&self) {
        self.callbacks.report_usage(FFI_VortexScanUsage {
            pruned_files: 1,
            ..Default::default()
        });
    }

    fn split_empty(&self) {
        let pruned = self.usage.snapshot().splits_pruned;
        let reported = self
            .reported_pruned_splits
            .fetch_max(pruned, Ordering::Relaxed);
        self.callbacks.report_usage(FFI_VortexScanUsage {
            empty_splits: 1,
            pruned_splits: pruned.saturating_sub(reported),
            ..Default::default()
        });
    }
}

/// Reports the end of a scan exactly once, including when the driver panics: the caller waits for
/// `on_finish` and would otherwise wait forever. A driver that was cancelled reports nothing, which
/// is what cancellation guarantees.
struct FinishGuard {
    callbacks: ScanCallbacks,
    finished: bool,
}

impl FinishGuard {
    fn finish(mut self, error: Option<String>) {
        self.finished = true;
        self.callbacks.finish(error);
    }
}

impl Drop for FinishGuard {
    fn drop(&mut self) {
        // A panicking driver drops its locals while unwinding out of `poll`, before the panic is
        // caught, so this is how a panic is distinguished from a cancellation.
        if !self.finished && std::thread::panicking() {
            self.callbacks
                .finish(Some("panic in the scan driver".to_string()));
        }
    }
}

const DEFAULT_MAX_SPLITS_IN_FLIGHT: usize = 4;

/// The error of a joined split task, if it failed or panicked.
fn scan_task_error(outcome: Result<VortexResult<()>, Box<dyn Any + Send>>) -> Option<String> {
    match outcome {
        Ok(Ok(())) => None,
        Ok(Err(e)) => Some(e.to_string()),
        Err(panic) => Some(panic_message(panic.as_ref())),
    }
}

/// The buckets of `FFI_VortexScanOptions` that a scan reads.
struct BucketPlan {
    bucket_rows: u64,
    /// Sorted and unique.
    buckets: Vec<u64>,
}

/// A split task of a scan and the rows of the file it reads, empty without buckets.
type SplitTask = (
    BoxFuture<'static, VortexResult<Option<FFI_VortexColumn>>>,
    Range<u64>,
);

/// The tasks of `scan` for the buckets of `plan`, each with the rows it reads. `boundaries` are
/// the split boundaries of the scan.
///
/// Each run of consecutive buckets is one execution over the rows of the run: an execution reads
/// only the rows of its range, so no task has rows outside the range given to it. An execution
/// has one task for each split in the range, in the order of the splits, or none if the filter
/// rules out the whole file. Another count would mean that the splits are not the ones computed
/// here, so it fails the scan instead of telling wrong rows. All buckets make one run, so the
/// whole file is one execution with the splits it has without buckets.
fn bucket_tasks(
    scan: &RepeatedScan<FFI_VortexColumn>,
    plan: &BucketPlan,
    boundaries: &[u64],
    row_count: u64,
) -> VortexResult<Vec<SplitTask>> {
    let mut result = Vec::new();
    let mut next = 0;
    while next < plan.buckets.len() {
        let first = plan.buckets[next];
        let mut end = first + 1;
        next += 1;
        while next < plan.buckets.len() && plan.buckets[next] == end {
            end += 1;
            next += 1;
        }

        let range = first * plan.bucket_rows..std::cmp::min(end * plan.bucket_rows, row_count);
        let tasks = scan.execute(Some(range.clone()))?;
        if tasks.is_empty() {
            continue;
        }

        let inner_begin = boundaries.partition_point(|&boundary| boundary <= range.start);
        let inner_end = boundaries.partition_point(|&boundary| boundary < range.end);
        let split_boundaries: Vec<u64> = std::iter::once(range.start)
            .chain(boundaries[inner_begin..inner_end].iter().copied())
            .chain(std::iter::once(range.end))
            .collect();
        if tasks.len() + 1 != split_boundaries.len() {
            vortex_bail!(
                "the Vortex scan made {} tasks for the {} splits of the rows [{}, {})",
                tasks.len(),
                split_boundaries.len() - 1,
                range.start,
                range.end
            );
        }
        for (task, rows) in tasks.into_iter().zip(split_boundaries.windows(2)) {
            result.push((task, rows[0]..rows[1]));
        }
    }
    Ok(result)
}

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
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_scan_create(
    reader: *const FFI_VortexReader,
    options: *const FFI_VortexScanOptions,
    callbacks: *const FFI_VortexScanCallbacks,
    error: *mut *mut c_char,
) -> *mut FFI_VortexScan {
    unsafe {
        ffi_wrap(error, std::ptr::null_mut(), || {
            let reader = &*reader;
            let _enter = reader.runtime.enter();
            // One scan per reader: everything that bounds the reads - the concurrency the read
            // callback was promised above all - is set up per scan, so a second one would double it.
            let scan_slot = ScanSlotGuard::take(&reader.scan_slot)?;
            let usage = Arc::new(ScanUsage::default());
            let mut builder = reader.file.scan().map_err(|e| e.to_string())?;

            let mut schema = reader.schema.clone();
            let mut max_splits_in_flight = DEFAULT_MAX_SPLITS_IN_FLIGHT;
            let mut report_empty_splits = false;
            let mut bucket_plan: Option<BucketPlan> = None;

            if !options.is_null() {
                let options = &*options;

                let mut projection: Option<Expression> = None;

                if !options.columns.is_null() {
                    let columns =
                        std::slice::from_raw_parts(options.columns, options.num_columns as usize);
                    let mut names = Vec::with_capacity(columns.len());
                    for &column in columns {
                        let name = CStr::from_ptr(column).to_str().map_err(|e| e.to_string())?;
                        names.push(name.to_string());
                    }
                    let mut fields = Vec::with_capacity(names.len());
                    for name in &names {
                        fields.push(
                            reader
                                .schema
                                .field_with_name(name)
                                .map_err(|e| e.to_string())?
                                .clone(),
                        );
                    }
                    let field_names: Vec<FieldName> = names
                        .iter()
                        .map(|name| FieldName::from(name.as_str()))
                        .collect();
                    projection = Some(select(field_names, root()));
                    schema = Arc::new(Schema::new(fields));
                }

                if options.row_index_column {
                    let name = row_index_column_name(&schema);
                    let row_idx_struct =
                        pack([(name.as_str(), row_idx())], Nullability::NonNullable);
                    projection = Some(merge([row_idx_struct, projection.unwrap_or_else(root)]));
                    let mut fields = Vec::with_capacity(schema.fields.len() + 1);
                    fields.push(Arc::new(Field::new(name, DataType::UInt64, false)));
                    fields.extend_from_slice(&schema.fields);
                    schema = Arc::new(Schema::new(fields));
                }

                if let Some(projection) = projection {
                    // `with_projection` and `with_filter` take an expression already bound to
                    // the file's type, which is where a column that is not in the file or a
                    // comparison of two types that cannot be compared is now caught.
                    builder = builder.with_projection(
                        projection
                            .bind(reader.file.dtype())
                            .map_err(|e| e.to_string())?,
                    );
                }

                if !options.filter.is_null() {
                    builder = builder.with_filter(
                        (*options.filter)
                            .expression()
                            .bind(reader.file.dtype())
                            .map_err(|e| e.to_string())?,
                    );
                    // Counting keeps every dictionary in memory, and only a filter skips splits.
                    builder = builder.with_usage(usage.clone());
                }

                if options.row_range_begin != 0 || options.row_range_end != 0 {
                    if options.row_range_begin > options.row_range_end {
                        return Err(format!(
                            "invalid row range [{}, {})",
                            options.row_range_begin, options.row_range_end
                        ));
                    }
                    builder =
                        builder.with_row_range(options.row_range_begin..options.row_range_end);
                }

                if options.row_selection_len != 0 {
                    let slice = std::slice::from_raw_parts(
                        options.row_selection_begin,
                        options.row_selection_len as usize,
                    );
                    let buffer = Buffer::copy_from(slice);
                    let buffer = StrictSortedBuffer::try_new(buffer).map_err(|e| e.to_string())?;
                    let selection = Selection::IncludeByIndex(buffer);
                    builder = builder.with_selection(selection);
                }

                if options.max_splits_in_flight != 0 {
                    max_splits_in_flight = options.max_splits_in_flight as usize;
                }

                report_empty_splits = options.report_empty_splits;

                if options.bucket_rows != 0 {
                    if options.row_range_begin != 0
                        || options.row_range_end != 0
                        || options.row_selection_len != 0
                    {
                        return Err(
                            "buckets cannot be combined with a row range or a row selection"
                                .to_string(),
                        );
                    }
                    let num_file_buckets = reader.file.row_count().div_ceil(options.bucket_rows);
                    let buckets: Vec<u64> = if options.buckets.is_null() {
                        (0..num_file_buckets).collect()
                    } else {
                        std::slice::from_raw_parts(options.buckets, options.num_buckets as usize)
                            .to_vec()
                    };
                    if !buckets.windows(2).all(|pair| pair[0] < pair[1])
                        || buckets.last().is_some_and(|&last| last >= num_file_buckets)
                    {
                        return Err(format!(
                            "the buckets to read are not sorted and unique buckets of the {num_file_buckets} buckets of the file"
                        ));
                    }
                    bucket_plan = Some(BucketPlan {
                        bucket_rows: options.bucket_rows,
                        buckets,
                    });
                }
            }

            let callbacks = {
                let callbacks = &*callbacks;
                ScanCallbacks {
                    context: callbacks.context as usize,
                    on_chunk: callbacks.on_chunk,
                    on_usage: callbacks.on_usage,
                    on_finish: callbacks.on_finish,
                    report_empty_splits,
                }
            };

            let session = reader.session.clone();
            let dtype = builder.dtype().map_err(|e| e.to_string())?;
            let mut builder = builder.map(move |chunk| {
                FFI_VortexColumn::batch(chunk, &dtype, &mut session.create_execution_ctx())
            });

            // A scan with buckets is given the natural splits of its columns, so that it knows the
            // rows of each task. Splits are not cut at the bucket boundaries: a split decodes the
            // whole chunk of every column it overlaps, and more splits cost more than the precision of
            // the buckets gains.
            let row_count = reader.file.row_count();
            let mut split_boundaries: Arc<[u64]> = Arc::from([]);
            if bucket_plan.is_some() {
                split_boundaries = builder
                    .full_file_splits()
                    .map_err(|e| e.to_string())?
                    .into();
                builder = builder.with_natural_splits(split_boundaries.clone());
            }

            // Why the splits are driven as futures over a channel rather than one thread per split:
            // Vortex does not separate the IO of a split from the CPU work of decoding it. The two
            // go to different queues (`spawn_io` and `spawn_cpu`), but a thread that is waiting for
            // a long read - an object storage one, say - is not free to do anything else meanwhile,
            // neither to start the IO of the next split nor to decode a chunk that is already here.
            // A thread per split would therefore have no IO prefetch at all, while prefetching is
            // exactly what saturates the network: many more splits can be in flight for reading
            // than can be decoded at once. Driving the splits as futures instead means every thread
            // that polls the executor polls all the split tasks in flight, which amounts to a poor
            // man's prefetch queue. This is expected to change once Vortex separates IO from CPU
            // work explicitly.
            //
            // `into_stream` and `into_iter` are on offer and are not what we want: they give back
            // a `Stream` that somebody would have to keep polling, pick their own concurrency, and
            // quietly swallow the splits that kept no rows. We need the chunks pushed instead,
            // held to `max_splits_in_flight`, and each labelled with the split it came from. `prepare` and
            // `execute` are just computation with no IO in them, so they belong right here.
            let scan = builder.prepare().map_err(|e| e.to_string())?;
            let tasks = match &bucket_plan {
                None => scan
                    .execute(None)
                    .map_err(|e| e.to_string())?
                    .into_iter()
                    .map(|task| (task, 0..0))
                    .collect::<Vec<_>>(),
                Some(plan) => bucket_tasks(&scan, plan, &split_boundaries, row_count)
                    .map_err(|e| e.to_string())?,
            };
            // Vortex counts a pruned file once for each run of buckets.
            let file_pruned = tasks.is_empty() && usage.snapshot().file_scans_pruned != 0;
            let usage_reporter = Arc::new(UsageReporter::new(callbacks, usage));
            if file_pruned {
                usage_reporter.file_pruned();
            }

            let max_splits_in_flight = std::cmp::max(max_splits_in_flight, 1);
            // Closing this channel is what cancels the scan.
            let (permit_sender, permits) = kanal::bounded_async::<()>(max_splits_in_flight);

            let handle = reader.runtime.handle();
            let spawner = handle.clone();
            let permits_for_tasks = permits.clone();

            let driver = handle.spawn(async move {
                let mut spawned = futures::stream::FuturesUnordered::new();
                let mut error: Option<String> = None;
                let guard = FinishGuard {
                    callbacks,
                    finished: false,
                };

                for (split_index, (task, rows)) in tasks.into_iter().enumerate() {
                    // Joining while waiting for a permit is what lets a failed split stop the
                    // scan when the caller is holding all of them.
                    let mut send = pin!(permit_sender.send(()).fuse());
                    loop {
                        futures::select_biased! {
                            outcome = spawned.select_next_some() => {
                                error = scan_task_error(outcome);
                                if error.is_some() {
                                    break;
                                }
                            }
                            result = send => {
                                // Only fails once the scan is cancelled, and then there is
                                // nobody left to report to.
                                if result.is_err() {
                                    return;
                                }
                                break;
                            }
                        }
                    }
                    if error.is_some() {
                        break;
                    }

                    let split_index = split_index as u64;
                    let permits = permits_for_tasks.clone();
                    let usage_reporter = usage_reporter.clone();
                    let task = spawner.spawn(async move {
                        match task.await {
                            Ok(Some(array)) => callbacks.deliver(Some(array), split_index, rows),
                            Ok(None) => {
                                usage_reporter.split_empty();
                                // Nothing was delivered, so the permit is returned here.
                                let result = callbacks.deliver(None, split_index, rows);
                                let _ = permits.try_recv();
                                result
                            }
                            Err(e) => Err(e),
                        }
                    });
                    // Joining a panicking task re-raises the panic; catching it here turns it
                    // into an error the caller can be told about.
                    spawned.push(AssertUnwindSafe(task).catch_unwind());
                }

                while error.is_none() {
                    match spawned.next().await {
                        None => break,
                        Some(outcome) => error = scan_task_error(outcome),
                    }
                }

                // Cancel whatever is still running after a failure, before reporting the end.
                drop(spawned);
                guard.finish(error);
            });

            Ok(Box::into_raw(Box::new(FFI_VortexScan {
                schema,
                permits,
                driver: Mutex::new(Some(driver)),
                scan_slot: scan_slot.into_slot(),
            })))
        })
    }
}

/// Exports the schema of the scan's chunks into `out_schema`, which the caller then owns and has
/// to release. Returns zero on success.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_scan_schema(
    scan: *const FFI_VortexScan,
    out_schema: *mut FFI_ArrowSchema,
    error: *mut *mut c_char,
) -> i32 {
    unsafe {
        ffi_wrap(error, -1, || {
            let scan = &*scan;
            let ffi_schema =
                FFI_ArrowSchema::try_from(scan.schema.as_ref()).map_err(|e| e.to_string())?;
            std::ptr::write(out_schema, ffi_schema);
            Ok(0)
        })
    }
}

/// Returns the capacity taken by `count` chunks the caller has finished with, letting the scan
/// read that many splits further ahead. Safe from any thread and a no-op once the scan has ended.
/// Must not be called from inside `on_chunk`.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_scan_release(scan: *const FFI_VortexScan, count: u64) {
    if scan.is_null() {
        return;
    }
    // Taking a permit can wake a task of a runtime that is already gone.
    let _drop_deferred = DropDeferredOnExit;
    let scan = unsafe { &*scan };
    for _ in 0..count {
        if scan.permits.try_recv().is_err() {
            break;
        }
    }
}

/// Cancels the scan; safe from any thread. Pending tasks are dropped and no callback happens after
/// this returns, except from a task that was already running - so stop driving the queues before
/// releasing the callbacks' context.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_scan_cancel(scan: *const FFI_VortexScan) {
    if scan.is_null() {
        return;
    }
    let _drop_deferred = DropDeferredOnExit;
    let scan = unsafe { &*scan };
    // Stops the driver from spawning any more split tasks.
    let _ = scan.permits.close();
    // Dropping the driver task cancels it, together with the split tasks it owns.
    let driver = scan.driver.lock().unwrap_or_else(|e| e.into_inner()).take();
    drop(driver);
}

/// Frees the scan. The queues must no longer be driven: no task of it may still be running.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_scan_free(scan: *mut FFI_VortexScan) {
    if !scan.is_null() {
        let _drop_deferred = DropDeferredOnExit;
        unsafe { drop(Box::from_raw(scan)) };
    }
}
