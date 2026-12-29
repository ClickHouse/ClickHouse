use std::ffi::{c_char, c_void, CStr, CString};
use std::ptr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::task::{Poll, Waker};

use arrow_array::ffi::{to_ffi, FFI_ArrowSchema};
use arrow_array::{Array, Int64Array, RecordBatch, StringArray, StructArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use futures::FutureExt;
use vortex::array::VortexSessionExecute;
use vortex::arrow::ArrowSessionExt;
use vortex::session::VortexSession;
use vortex::VortexSessionDefault;

use super::*;
use crate::exporter::*;
use crate::expr::*;
use crate::runtime::*;
use crate::scan::*;
use crate::writer::*;

unsafe extern "C" fn write_to_vec(context: *mut c_void, data: *const u8, length: u64) -> i32 {
    let out = unsafe { &mut *(context as *mut Vec<u8>) };
    out.extend_from_slice(unsafe { std::slice::from_raw_parts(data, length as usize) });
    0
}

/// A file in memory that keeps count of how often the read callback was entered.
struct TestFile {
    data: Vec<u8>,
    reads: AtomicUsize,
    /// Turns every read into a failure.
    fail_reads: AtomicBool,
}

impl TestFile {
    fn new(data: Vec<u8>) -> Self {
        Self {
            data,
            reads: AtomicUsize::new(0),
            fail_reads: AtomicBool::new(false),
        }
    }

    fn context(&mut self) -> *mut c_void {
        self as *mut TestFile as *mut c_void
    }

    fn reads(&self) -> usize {
        self.reads.load(Ordering::Relaxed)
    }
}

unsafe extern "C" fn read_from_vec(
    context: *mut c_void,
    offset: u64,
    length: u64,
    out: *mut u8,
) -> i32 {
    let file = unsafe { &*(context as *const TestFile) };
    file.reads.fetch_add(1, Ordering::Relaxed);
    if file.fail_reads.load(Ordering::Relaxed) {
        return 1;
    }
    let Some(end) = offset.checked_add(length) else {
        return 1;
    };
    if end > file.data.len() as u64 {
        return 1;
    }
    unsafe {
        std::ptr::copy_nonoverlapping(
            file.data.as_ptr().add(offset as usize),
            out,
            length as usize,
        )
    };
    0
}

/// Stands in for ClickHouse: worker threads that drain the queues whenever notified.
struct TestHost {
    runtime: *mut FFI_VortexRuntime,
    state: Arc<TestHostState>,
    workers: Vec<std::thread::JoinHandle<()>>,
}

struct TestHostState {
    runtime: AtomicUsize,
    mutex: Mutex<bool>,
    condvar: Condvar,
    stop: AtomicBool,
    panicked: AtomicBool,
    /// The tasks the workers ran.
    tasks_run: AtomicUsize,
}

unsafe extern "C" fn test_notify(context: *mut c_void, _queue: FFI_VortexTaskQueue) {
    let state = unsafe { &*(context as *const TestHostState) };
    {
        let mut ready = state.mutex.lock().unwrap_or_else(|e| e.into_inner());
        *ready = true;
    }
    state.condvar.notify_all();
}

impl TestHost {
    fn new(num_workers: usize) -> Self {
        let state = Arc::new(TestHostState {
            runtime: AtomicUsize::new(0),
            mutex: Mutex::new(false),
            condvar: Condvar::new(),
            stop: AtomicBool::new(false),
            panicked: AtomicBool::new(false),
            tasks_run: AtomicUsize::new(0),
        });
        let context = Arc::as_ptr(&state) as *mut c_void;
        let runtime = unsafe { vortex_ffi_runtime_new(context, Some(test_notify)) };
        state.runtime.store(runtime as usize, Ordering::Release);

        let workers = (0..num_workers)
            .map(|_| {
                let state = Arc::clone(&state);
                std::thread::spawn(move || {
                    let runtime = state.runtime.load(Ordering::Acquire) as *const FFI_VortexRuntime;
                    while !state.stop.load(Ordering::Relaxed) {
                        let mut error: *mut c_char = std::ptr::null_mut();
                        let cpu = unsafe {
                            vortex_ffi_runtime_run(runtime, FFI_VortexTaskQueue::CPU, 8, &mut error)
                        };
                        let io = unsafe {
                            vortex_ffi_runtime_run(runtime, FFI_VortexTaskQueue::IO, 8, &mut error)
                        };
                        if cpu < 0 || io < 0 {
                            state.panicked.store(true, Ordering::Relaxed);
                            if !error.is_null() {
                                unsafe { vortex_ffi_free_string(error) };
                            }
                            continue;
                        }
                        if cpu > 0 || io > 0 {
                            state
                                .tasks_run
                                .fetch_add((cpu + io) as usize, Ordering::Relaxed);
                            continue;
                        }
                        let ready = state.mutex.lock().unwrap_or_else(|e| e.into_inner());
                        let _unused = state
                            .condvar
                            .wait_timeout(ready, std::time::Duration::from_millis(5))
                            .unwrap_or_else(|e| e.into_inner());
                    }
                })
            })
            .collect();

        Self {
            runtime,
            state,
            workers,
        }
    }

    fn runtime(&self) -> *const FFI_VortexRuntime {
        self.runtime
    }

    fn tasks_run(&self) -> usize {
        self.state.tasks_run.load(Ordering::Relaxed)
    }

    /// Brings the workers down, so that scans and readers can be freed with nothing running.
    fn stop(&mut self) {
        self.state.stop.store(true, Ordering::Relaxed);
        self.state.condvar.notify_all();
        for worker in self.workers.drain(..) {
            worker.join().expect("worker panicked");
        }
    }
}

impl Drop for TestHost {
    fn drop(&mut self) {
        self.stop();
        unsafe { vortex_ffi_runtime_free(self.runtime) };
    }
}

#[derive(Debug, PartialEq)]
struct TestColumn {
    data: Vec<u8>,
    offsets: Vec<u64>,
    nulls: Vec<u8>,
    children: Vec<TestColumn>,
}

impl TestColumn {
    unsafe fn read(info: FFI_VortexColumnView, field: &Field) -> Self {
        let child_fields: &[Arc<Field>] = match field.data_type() {
            DataType::Struct(fields) => fields,
            DataType::List(field) | DataType::FixedSizeList(field, _) | DataType::Map(field, _) => {
                std::slice::from_ref(field)
            }
            _ => &[],
        };
        assert_eq!(info.num_children, child_fields.len());
        let children = child_fields
            .iter()
            .enumerate()
            .map(|(i, field)| unsafe { Self::read(vortex_ffi_column_child(info, i), field) })
            .collect();
        let list = matches!(
            field.data_type(),
            DataType::List(_) | DataType::FixedSizeList(..) | DataType::Map(..)
        );
        let with_offsets =
            list || matches!(field.data_type(), DataType::Utf8View | DataType::BinaryView);
        let mut data = vec![0; info.value_bytes];
        let mut offsets = vec![0; if with_offsets { info.rows } else { 0 }];
        let mut nulls = vec![
            0;
            if field.is_nullable() && !list {
                info.rows
            } else {
                0
            }
        ];
        if *field.data_type() == DataType::Null {
            nulls.fill(1);
        } else {
            let mut error = ptr::null_mut();
            assert_eq!(
                unsafe {
                    vortex_ffi_column_write(
                        info,
                        data.as_mut_ptr(),
                        data.len(),
                        offsets.as_mut_ptr(),
                        offsets.len(),
                        nulls.as_mut_ptr(),
                        nulls.len(),
                        &mut error,
                    )
                },
                0,
                "{}",
                unsafe { CStr::from_ptr(error) }.to_string_lossy()
            );
        }
        Self {
            data,
            offsets,
            nulls,
            children,
        }
    }

    /// Reads the rest of the split as one block. Before that, it reads the split in blocks
    /// of several sizes and checks that they add up to the same block.
    unsafe fn read_split(split: &mut FFI_VortexSplit, field: &Field) -> Self {
        let rows = split.rows_left();
        let start = split.offset();
        let mut last = false;

        // Bounds the number of blocks, so that the big scan tests stay fast.
        let block_sizes = [1, 2, 3, rows / 2 + 1, rows.saturating_sub(1)]
            .into_iter()
            .filter(|&size| size > 0 && size < rows && rows / size <= 10_000);
        let blocks = block_sizes
            .map(|max_rows| {
                split.rewind(start);
                let mut blocks: Option<Self> = None;
                while !last {
                    let view = unsafe { vortex_ffi_split_next(split, max_rows, &mut last) };
                    assert!(view.rows > 0 && view.rows <= max_rows);
                    let block = unsafe { Self::read(view, field) };
                    match &mut blocks {
                        Some(blocks) => blocks.append(block),
                        None => blocks = Some(block),
                    }
                }
                last = false;
                (max_rows, blocks)
            })
            .collect::<Vec<_>>();

        split.rewind(start);
        let whole =
            unsafe { Self::read(vortex_ffi_split_next(split, usize::MAX, &mut last), field) };
        assert!(last);

        for (max_rows, blocks) in blocks {
            assert_eq!(blocks.as_ref(), Some(&whole), "blocks of {max_rows} rows");
        }
        whole
    }

    /// Appends the next block. Its end offsets start again from zero, so they are rebased
    /// on the last end offset, which counts bytes for strings and elements for lists.
    fn append(&mut self, block: Self) {
        let base = self.offsets.last().copied().unwrap_or(0);
        self.data.extend(block.data);
        self.offsets
            .extend(block.offsets.iter().map(|end| end + base));
        self.nulls.extend(block.nulls);
        for (child, block) in self.children.iter_mut().zip(block.children) {
            child.append(block);
        }
    }

    fn integers(&self) -> impl Iterator<Item = i64> + '_ {
        self.data
            .as_chunks::<8>()
            .0
            .iter()
            .copied()
            .map(i64::from_ne_bytes)
    }
}

struct TestBatch {
    schema: SchemaRef,
    rows: usize,
    columns: Vec<TestColumn>,
}

struct TestConsumer {
    schema: Mutex<Option<SchemaRef>>,
    chunks: Mutex<Vec<(u64, TestBatch)>>,
    /// The rows of the file of each delivered split, by split index.
    split_rows: Mutex<Vec<(u64, std::ops::Range<u64>)>>,
    finished: Mutex<Option<Option<String>>>,
    condvar: Condvar,
    /// Rejects this one split.
    fail_on_split: Option<u64>,
    /// Rejects every chunk, leaving no permit for anyone to give back.
    fail_all: bool,
    /// Delivered and not yet released, and the high-water mark of that.
    outstanding: AtomicUsize,
    max_outstanding: AtomicUsize,
}

impl TestConsumer {
    fn new(fail_on_split: Option<u64>) -> Arc<Self> {
        Self::with_failures(fail_on_split, false)
    }

    fn new_failing_all() -> Arc<Self> {
        Self::with_failures(None, true)
    }

    fn with_failures(fail_on_split: Option<u64>, fail_all: bool) -> Arc<Self> {
        Arc::new(Self {
            schema: Mutex::new(None),
            chunks: Mutex::new(Vec::new()),
            split_rows: Mutex::new(Vec::new()),
            finished: Mutex::new(None),
            condvar: Condvar::new(),
            fail_on_split,
            fail_all,
            outstanding: AtomicUsize::new(0),
            max_outstanding: AtomicUsize::new(0),
        })
    }

    fn scan_callbacks(self: &Arc<Self>) -> FFI_VortexScanCallbacks {
        FFI_VortexScanCallbacks {
            context: Arc::as_ptr(self) as *mut c_void,
            on_chunk: test_on_chunk,
            on_empty_split: test_on_empty_split,
            on_finish: test_on_finish,
        }
    }

    fn wait(&self) -> Option<String> {
        self.wait_for(std::time::Duration::from_secs(60))
            .expect("the scan did not finish")
    }

    /// `None` if the end never arrived within `timeout`.
    fn wait_for(&self, timeout: std::time::Duration) -> Option<Option<String>> {
        let deadline = std::time::Instant::now() + timeout;
        let mut finished = self.finished.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if let Some(error) = finished.as_ref() {
                return Some(error.clone());
            }
            let now = std::time::Instant::now();
            if now >= deadline {
                return None;
            }
            let (guard, _) = self
                .condvar
                .wait_timeout(finished, deadline - now)
                .unwrap_or_else(|e| e.into_inner());
            finished = guard;
        }
    }

    fn rows(&self) -> usize {
        self.chunks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .map(|(_, batch)| batch.rows)
            .sum()
    }

    fn split_indices(&self) -> Vec<u64> {
        let mut indices: Vec<u64> = self
            .chunks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .map(|(index, _)| *index)
            .collect();
        indices.sort_unstable();
        indices
    }
}

unsafe extern "C" fn test_on_chunk(
    context: *mut c_void,
    split: *mut FFI_VortexSplit,
    split_index: u64,
    row_begin: u64,
    row_end: u64,
) -> i32 {
    let split = unsafe { split.as_mut() };
    let consumer = unsafe { &*(context as *const TestConsumer) };
    if consumer.fail_all || consumer.fail_on_split == Some(split_index) {
        return 1;
    }
    let Some(split) = split else { return 0 };
    let outstanding = consumer.outstanding.fetch_add(1, Ordering::Relaxed) + 1;
    consumer
        .max_outstanding
        .fetch_max(outstanding, Ordering::Relaxed);

    let schema = consumer
        .schema
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clone()
        .expect("schema is set before the scan starts");
    let rows = split.rows_left();
    let root = Field::new("", DataType::Struct(schema.fields().clone()), false);
    let columns = unsafe { TestColumn::read_split(split, &root) }.children;
    let batch = TestBatch {
        schema,
        rows,
        columns,
    };
    consumer
        .chunks
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .push((split_index, batch));
    consumer
        .split_rows
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .push((split_index, row_begin..row_end));
    0
}

unsafe extern "C" fn test_on_empty_split(_context: *mut c_void, _pruned_splits: u64) {}

unsafe extern "C" fn test_on_finish(context: *mut c_void, error: *const c_char) {
    let consumer = unsafe { &*(context as *const TestConsumer) };
    let message = if error.is_null() {
        None
    } else {
        Some(
            unsafe { CStr::from_ptr(error) }
                .to_string_lossy()
                .into_owned(),
        )
    };
    {
        let mut finished = consumer.finished.lock().unwrap_or_else(|e| e.into_inner());
        assert!(finished.is_none(), "on_finish called twice");
        *finished = Some(message);
    }
    consumer.condvar.notify_all();
}

fn test_batch(ids: Vec<i64>, names: Vec<Option<&str>>) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(names)),
        ],
    )
    .expect("valid batch")
}

fn temporal_batch() -> RecordBatch {
    use arrow_array::{Date32Array, TimestampMicrosecondArray};
    let schema = Arc::new(Schema::new(vec![
        Field::new("d", DataType::Date32, false),
        Field::new(
            "ts",
            DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some("UTC".into())),
            false,
        ),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Date32Array::from(vec![10, 20, 30])),
            Arc::new(
                TimestampMicrosecondArray::from(vec![1_000_000i64, 2_000_000, 3_000_000])
                    .with_timezone("UTC"),
            ),
        ],
    )
    .expect("valid batch")
}

fn scan_options() -> FFI_VortexScanOptions {
    FFI_VortexScanOptions {
        columns: std::ptr::null(),
        num_columns: 0,
        filter: std::ptr::null(),
        row_range_begin: 0,
        row_range_end: 0,
        row_selection_begin: ptr::null(),
        row_selection_len: 0,
        row_index_column: false,
        max_splits_in_flight: 0,
        // The tests below assert on the split sequence, so they ask for the empty ones too.
        report_empty_splits: true,
        bucket_rows: 0,
        buckets: ptr::null(),
        num_buckets: 0,
    }
}

fn reader_options(io_concurrency: u32, coalesce: Option<(u64, u64)>) -> FFI_VortexReaderOptions {
    let (coalesce_max_gap_bytes, coalesce_max_read_bytes) = coalesce.unwrap_or((0, 0));
    FFI_VortexReaderOptions {
        io_concurrency,
        coalesce_max_gap_bytes,
        coalesce_max_read_bytes,
        footer: ptr::null(),
    }
}

unsafe fn open_reader(
    runtime: *const FFI_VortexRuntime,
    file: &mut TestFile,
    options: &FFI_VortexReaderOptions,
) -> *mut FFI_VortexReader {
    let mut error: *mut c_char = std::ptr::null_mut();
    let file_size = file.data.len() as u64;
    let reader = unsafe {
        vortex_ffi_reader_open(
            runtime,
            file.context(),
            read_from_vec,
            file_size,
            options,
            &mut error,
        )
    };
    assert!(!reader.is_null(), "{:?}", unsafe { CStr::from_ptr(error) });
    reader
}

unsafe fn write_file(batches: Vec<RecordBatch>) -> Vec<u8> {
    unsafe { write_file_with_options(ptr::null(), batches, ptr::null()) }
}

/// Writes on `runtime`, or on a runtime of the writer's own if it is null.
unsafe fn write_file_with_options(
    runtime: *const FFI_VortexRuntime,
    batches: Vec<RecordBatch>,
    options: *const FFI_VortexWriterOptions,
) -> Vec<u8> {
    let mut file = Vec::<u8>::new();
    let mut error: *mut c_char = std::ptr::null_mut();
    unsafe {
        let mut ffi_schema =
            FFI_ArrowSchema::try_from(batches[0].schema().as_ref()).expect("schema");
        let writer = vortex_ffi_writer_create(
            runtime,
            &mut file as *mut Vec<u8> as *mut c_void,
            write_to_vec,
            &mut ffi_schema,
            options,
            &mut error,
        );
        std::mem::forget(ffi_schema);
        assert!(!writer.is_null(), "{:?}", CStr::from_ptr(error));

        for batch in batches {
            let (mut ffi_array, mut ffi_schema) =
                to_ffi(&StructArray::from(batch).into_data()).expect("to_ffi");
            let result =
                vortex_ffi_writer_write(writer, &mut ffi_array, &mut ffi_schema, &mut error);
            std::mem::forget(ffi_array);
            std::mem::forget(ffi_schema);
            assert_eq!(result, 0, "{:?}", CStr::from_ptr(error));
        }
        assert_eq!(
            vortex_ffi_writer_finish(writer, &mut error),
            0,
            "{:?}",
            CStr::from_ptr(error)
        );
        vortex_ffi_writer_free(writer);
    }
    file
}

/// The consumer has to be told the scan's schema before the scan exists, because it starts
/// producing immediately.
unsafe fn expected_scan_schema(
    reader: *mut FFI_VortexReader,
    options: &FFI_VortexScanOptions,
) -> SchemaRef {
    let mut error: *mut c_char = std::ptr::null_mut();
    let mut ffi_schema = FFI_ArrowSchema::empty();
    assert_eq!(
        unsafe { vortex_ffi_reader_schema(reader, &mut ffi_schema, &mut error) },
        0
    );
    let file_schema = Schema::try_from(&ffi_schema).expect("schema");
    let mut fields: Vec<Field> = if options.columns.is_null() {
        file_schema
            .fields()
            .iter()
            .map(|field| field.as_ref().clone())
            .collect()
    } else {
        (0..options.num_columns as usize)
            .map(|i| {
                let name = unsafe { CStr::from_ptr(*options.columns.add(i)) }
                    .to_str()
                    .expect("utf-8 name");
                file_schema
                    .field_with_name(name)
                    .expect("a column of the file")
                    .clone()
            })
            .collect()
    };
    if options.row_index_column {
        let name = row_index_column_name(&Schema::new(fields.clone()));
        fields.insert(0, Field::new(name, DataType::UInt64, false));
    }
    Arc::new(Schema::new(fields))
}

unsafe fn start_scan(
    reader: *mut FFI_VortexReader,
    options: &FFI_VortexScanOptions,
    consumer: &Arc<TestConsumer>,
) -> *mut FFI_VortexScan {
    let schema = unsafe { expected_scan_schema(reader, options) };
    *consumer.schema.lock().expect("lock") = Some(schema.clone());

    let scan_callbacks = consumer.scan_callbacks();
    let mut error: *mut c_char = std::ptr::null_mut();
    let scan = unsafe { vortex_ffi_scan_create(reader, options, &scan_callbacks, &mut error) };
    assert!(!scan.is_null(), "{:?}", unsafe { CStr::from_ptr(error) });

    let mut ffi_schema = FFI_ArrowSchema::empty();
    assert_eq!(
        unsafe { vortex_ffi_scan_schema(scan, &mut ffi_schema, &mut error) },
        0
    );
    assert_eq!(Schema::try_from(&ffi_schema).expect("schema"), *schema);
    scan
}

unsafe fn run_scan(
    reader: *mut FFI_VortexReader,
    options: &FFI_VortexScanOptions,
    fail_on_split: Option<u64>,
    release: bool,
) -> Arc<TestConsumer> {
    let consumer = TestConsumer::new(fail_on_split);
    let scan = unsafe { start_scan(reader, options, &consumer) };

    if release {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        loop {
            let released = consumer.outstanding.swap(0, Ordering::Relaxed);
            if released > 0 {
                unsafe { vortex_ffi_scan_release(scan, released as u64) };
            }
            if consumer.finished.lock().expect("lock").is_some() {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "the scan did not finish"
            );
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }
    consumer.wait();
    unsafe { vortex_ffi_scan_free(scan) };
    consumer
}

/// Names of this process's threads. Linux only; empty anywhere else.
fn thread_names() -> Vec<String> {
    let Ok(tasks) = std::fs::read_dir("/proc/self/task") else {
        return Vec::new();
    };
    tasks
        .flatten()
        .filter_map(|task| std::fs::read_to_string(task.path().join("comm")).ok())
        .map(|name| name.trim().to_string())
        .collect()
}

#[test]
fn ffi_roundtrip() {
    let mut error: *mut c_char = std::ptr::null_mut();

    let file = unsafe {
        write_file(vec![
            test_batch(vec![1, 2, 3], vec![Some("a"), None, Some("c")]),
            test_batch(vec![4, 5], vec![Some("d"), Some("e")]),
        ])
    };
    assert_eq!(&file[0..4], b"VTXF");

    let host = TestHost::new(2);
    let mut test_file = TestFile::new(file.clone());
    unsafe {
        let reader = open_reader(host.runtime(), &mut test_file, &reader_options(1, None));
        assert_eq!(vortex_ffi_reader_row_count(reader), 5);

        let mut ffi_schema = FFI_ArrowSchema::empty();
        assert_eq!(
            vortex_ffi_reader_schema(reader, &mut ffi_schema, &mut error),
            0
        );
        let schema = Schema::try_from(&ffi_schema).expect("schema");
        assert_eq!(schema.field(0).name(), "id");
        assert_eq!(schema.field(1).name(), "name");

        let consumer = run_scan(reader, &scan_options(), None, true);
        assert_eq!(consumer.rows(), 5);
        let indices = consumer.split_indices();
        assert!(indices
            .iter()
            .enumerate()
            .all(|(i, index)| *index == i as u64));

        let column = CString::new("name").expect("valid name");
        let columns = [column.as_ptr()];
        let mut options = scan_options();
        options.columns = columns.as_ptr();
        options.num_columns = 1;
        let consumer = run_scan(reader, &options, None, true);
        assert_eq!(consumer.rows(), 5);
        let chunks = consumer.chunks.lock().expect("lock");
        assert_eq!(chunks[0].1.columns.len(), 1);
        assert_eq!(chunks[0].1.schema.field(0).name(), "name");
        drop(chunks);

        let id = CString::new("id").expect("valid name");
        let id_column = vortex_ffi_expr_column(id.as_ptr(), std::ptr::null_mut());
        let threshold =
            vortex_ffi_expr_literal_int(FFI_VortexPrimitiveType::I64, 2, std::ptr::null_mut());
        let filter = vortex_ffi_expr_compare(
            FFI_VortexComparisonOperator::Gt,
            id_column,
            threshold,
            std::ptr::null_mut(),
        );
        assert!(!filter.is_null());
        let mut options = scan_options();
        options.filter = filter;
        let consumer = run_scan(reader, &options, None, true);
        vortex_ffi_expr_free(filter);
        vortex_ffi_expr_free(threshold);
        vortex_ffi_expr_free(id_column);
        assert_eq!(consumer.rows(), 3);

        let mut options = scan_options();
        options.row_range_begin = 1;
        options.row_range_end = 4;
        let consumer = run_scan(reader, &options, None, true);
        assert_eq!(consumer.rows(), 3);

        let consumer = run_scan(reader, &scan_options(), Some(0), true);
        let error_message = consumer.wait().expect("the scan must fail");
        assert!(error_message.contains("convert"), "{error_message}");

        vortex_ffi_reader_free(reader);
    }

    unsafe {
        let mut truncated = TestFile::new(file[0..file.len() / 2].to_vec());
        let options = reader_options(1, None);
        let reader = vortex_ffi_reader_open(
            host.runtime(),
            truncated.context(),
            read_from_vec,
            truncated.data.len() as u64,
            &options,
            &mut error,
        );
        assert!(reader.is_null());
        assert!(!error.is_null());
        vortex_ffi_free_string(error);
    }
}

#[test]
fn ffi_writer_compact() {
    use arrow_array::Float64Array;
    let values: Vec<f64> = (0..20000).map(|i| (i as f64 * 0.37).sin() * 1e6).collect();
    let batch = RecordBatch::try_from_iter(vec![(
        "f",
        Arc::new(Float64Array::from(values.clone())) as arrow_array::ArrayRef,
    )])
    .unwrap();
    let write = |compression| unsafe {
        write_file_with_options(
            ptr::null(),
            vec![batch.clone()],
            &FFI_VortexWriterOptions {
                compression,
                ..Default::default()
            },
        )
    };
    let (default, compact) = (
        write(FFI_VortexCompression::Default),
        write(FFI_VortexCompression::Compact),
    );
    assert!(
        compact.len() < default.len(),
        "compact: {} bytes, default: {} bytes",
        compact.len(),
        default.len()
    );

    let mut file = TestFile::new(compact);
    let host = TestHost::new(2);
    unsafe {
        let reader = open_reader(host.runtime(), &mut file, &reader_options(1, None));
        let consumer = run_scan(reader, &scan_options(), None, true);
        vortex_ffi_reader_free(reader);
        let mut chunks = consumer.chunks.lock().unwrap();
        chunks.sort_by_key(|(offset, _)| *offset);
        let data: Vec<u8> = chunks
            .iter()
            .flat_map(|(_, batch)| batch.columns[0].data.iter().copied())
            .collect();
        assert_eq!(
            data,
            values
                .iter()
                .flat_map(|v| v.to_ne_bytes())
                .collect::<Vec<_>>()
        );
    }
}

/// A writer on a runtime that other threads run as well writes the same bytes as a writer that
/// does all of the work on the calling thread, and the other threads do take part.
#[test]
fn ffi_writer_threads_write_identical_files() {
    use arrow_array::Float64Array;
    // Several chunks of numbers and strings, so that there are compression tasks to share.
    let batches: Vec<RecordBatch> = (0..8)
        .map(|batch| {
            let rows = 0..20_000i64;
            let ids: Vec<i64> = rows
                .clone()
                .map(|i| batch * 20_000 + i * 7 % 1000)
                .collect();
            let names: Vec<String> = rows.clone().map(|i| format!("name {}", i % 377)).collect();
            let values: Vec<f64> = rows.map(|i| (i as f64 * 0.37).sin() * 1e6).collect();
            RecordBatch::try_from_iter(vec![
                (
                    "id",
                    Arc::new(Int64Array::from(ids)) as arrow_array::ArrayRef,
                ),
                (
                    "name",
                    Arc::new(StringArray::from(names)) as arrow_array::ArrayRef,
                ),
                (
                    "value",
                    Arc::new(Float64Array::from(values)) as arrow_array::ArrayRef,
                ),
            ])
            .unwrap()
        })
        .collect();
    for compact in [false, true] {
        let options = FFI_VortexWriterOptions {
            compression: if compact {
                FFI_VortexCompression::Compact
            } else {
                FFI_VortexCompression::Default
            },
            ..Default::default()
        };
        let alone = unsafe { write_file_with_options(ptr::null(), batches.clone(), &options) };
        let host = TestHost::new(4);
        let shared = unsafe { write_file_with_options(host.runtime(), batches.clone(), &options) };
        assert!(
            host.tasks_run() > 0,
            "compact: {compact}, the workers ran no tasks"
        );
        assert!(!host.state.panicked.load(Ordering::Relaxed));
        assert!(
            alone == shared,
            "compact: {compact}, {} bytes alone and {} bytes with workers",
            alone.len(),
            shared.len()
        );
    }
}

#[test]
fn ffi_export_clickhouse_buffers() {
    use arrow_array::types::Int64Type;
    use arrow_array::{BooleanArray, Date64Array, Decimal128Array, ListArray, Time32SecondArray};
    let list = ListArray::from_iter_primitive::<Int64Type, _, _>([
        Some(vec![Some(1), None]),
        Some(vec![Some(99)]),
        None,
        Some(vec![Some(4)]),
    ]);
    let fields = vec![
        Field::new("a", list.data_type().clone(), true),
        Field::new("s", DataType::Utf8, true),
        Field::new("b", DataType::Boolean, false),
    ]
    .into();
    let tuple = StructArray::new(
        fields,
        vec![
            Arc::new(list),
            Arc::new(StringArray::from(vec![
                Some("a long string with a zero\0byte"),
                Some("hidden"),
                None,
                Some(""),
            ])),
            Arc::new(BooleanArray::from(vec![true, true, false, true])),
        ],
        Some(vec![true, false, true, true].into()),
    );
    let decimals = Decimal128Array::from(vec![Some(-17), None, Some(0), Some(99999)])
        .with_precision_and_scale(6, 2)
        .unwrap();
    let batch = RecordBatch::try_from_iter(vec![
        ("t", Arc::new(tuple) as arrow_array::ArrayRef),
        ("d", Arc::new(decimals)),
        (
            "day",
            Arc::new(Date64Array::from(vec![0, 86400000, 172800000, 259200000])),
        ),
        (
            "time",
            Arc::new(Time32SecondArray::from(vec![0, 1, 3600, 86399])),
        ),
    ])
    .unwrap();
    let mut file = TestFile::new(unsafe { write_file(vec![batch]) });
    let host = TestHost::new(2);
    unsafe {
        let reader = open_reader(host.runtime(), &mut file, &reader_options(1, None));
        let consumer = run_scan(reader, &scan_options(), None, true);
        vortex_ffi_reader_free(reader);
        let chunks = consumer.chunks.lock().unwrap();
        let cols = &chunks[0].1.columns;
        assert_eq!(cols[0].nulls, [0, 1, 0, 0]);
        let fields = &cols[0].children;
        assert_eq!(fields[0].offsets, [2, 2, 2, 3]);
        let elements = &fields[0].children[0];
        assert_eq!(elements.integers().collect::<Vec<_>>(), [1, 0, 4]);
        assert_eq!(elements.nulls, [0, 1, 0]);
        assert_eq!(fields[1].data, b"a long string with a zero\0byte");
        let n = fields[1].data.len() as u64;
        assert_eq!(fields[1].offsets, [n, n, n, n]);
        assert_eq!(fields[2].data, [1, 0, 0, 1]);
        assert_eq!(
            cols[1].data,
            [-17i32, 0, 0, 99999].map(i32::to_ne_bytes).concat()
        );
        assert_eq!(cols[1].nulls, [0, 1, 0, 0]);
        assert_eq!(
            cols[2].data,
            [0u32, 86400, 172800, 259200].map(u32::to_ne_bytes).concat()
        );
        assert_eq!(cols[3].integers().collect::<Vec<_>>(), [0, 1, 3600, 86399]);
    }
}

#[test]
fn ffi_export_block_ranges() {
    use vortex::array::arrays::{ListArray, PrimitiveArray, StructArray, VarBinViewArray};
    use vortex::array::validity::Validity;
    use vortex::array::IntoArray;

    let session = VortexSession::default();
    let mut ctx = session.create_execution_ctx();
    let strings = VarBinViewArray::from_iter_nullable_str([
        Some("first"),
        None,
        Some("a non-inlined string"),
        Some(""),
        Some("last"),
    ]);
    let lists = ListArray::new(
        strings.into_array(),
        PrimitiveArray::from_iter([0u64, 1, 1, 3, 4, 5]).into_array(),
        Validity::NonNullable,
        &mut ctx,
    );
    let batch = StructArray::from_fields(&[("strings", lists.into_array())])
        .unwrap()
        .into_array();
    let field = session.arrow().to_arrow_field("", batch.dtype()).unwrap();
    let root = FFI_VortexColumn::batch(batch.clone(), batch.dtype(), &mut ctx).unwrap();
    let mut split = FFI_VortexSplit::new(root);
    let mut last = false;
    for (i, (list_ends, string_ends, nulls, bytes)) in [
        (&[1, 1][..], &[5][..], &[0][..], b"first".as_slice()),
        (&[2, 3], &[0, 20, 20], &[1, 0, 0], b"a non-inlined string"),
        (&[1], &[4], &[0], b"last"),
    ]
    .into_iter()
    .enumerate()
    {
        let view = unsafe { vortex_ffi_split_next(&mut split, 2, &mut last) };
        assert_eq!(view.rows, list_ends.len());
        assert_eq!(last, i == 2);
        let block = unsafe { TestColumn::read(view, &field) };
        let lists = &block.children[0];
        assert_eq!(lists.offsets, list_ends);
        let strings = &lists.children[0];
        assert_eq!(strings.offsets, string_ends);
        assert_eq!(strings.nulls, nulls);
        assert_eq!(strings.data, bytes);
    }
}

#[test]
fn ffi_export_list_views() {
    use vortex::array::arrays::{ListViewArray, PrimitiveArray, StructArray};
    use vortex::array::validity::Validity;
    use vortex::array::IntoArray;

    let elements = PrimitiveArray::from_iter(0i64..260).into_array();
    let session = VortexSession::default();
    let mut ctx = session.create_execution_ctx();
    let mut lists = |offsets: [u8; 2], sizes: [u8; 2]| {
        ListViewArray::new(
            elements.clone(),
            PrimitiveArray::from_iter(offsets).into_array(),
            PrimitiveArray::from_iter(sizes).into_array(),
            Validity::NonNullable,
            &mut ctx,
        )
    };
    let batch = StructArray::from_fields(&[
        ("overlap", lists([3, 2], [2, 3]).into_array()),
        ("narrow", lists([250, 255], [5, 5]).into_array()),
    ])
    .unwrap()
    .into_array();
    let field = session.arrow().to_arrow_field("", batch.dtype()).unwrap();
    let root = FFI_VortexColumn::batch(batch.clone(), batch.dtype(), &mut ctx).unwrap();
    let column = unsafe { TestColumn::read_split(&mut FFI_VortexSplit::new(root), &field) };
    let lists = &column.children;
    assert_eq!(lists[0].offsets, [2, 5]);
    assert_eq!(
        lists[0].children[0].integers().collect::<Vec<_>>(),
        [3, 4, 2, 3, 4]
    );
    assert_eq!(lists[1].offsets, [5, 10]);
    assert_eq!(
        lists[1].children[0].integers().collect::<Vec<_>>(),
        (250..260).collect::<Vec<_>>()
    );
}

#[test]
fn ffi_export_uuid_and_map() {
    use arrow_array::{
        builder::{Int64Builder, MapBuilder, StringBuilder},
        FixedSizeBinaryArray,
    };
    use arrow_schema::extension::Uuid;
    let mut map = MapBuilder::new(None, StringBuilder::new(), Int64Builder::new());
    map.keys().append_value("one");
    map.values().append_value(1);
    map.keys().append_value("missing");
    map.values().append_null();
    map.append(true).unwrap();
    map.append(false).unwrap();
    let map = map.finish();
    let uuid = FixedSizeBinaryArray::try_from_sparse_iter_with_size(
        [Some(std::array::from_fn::<_, 16, _>(|i| i as u8)), None].into_iter(),
        16,
    )
    .unwrap();
    let schema = Schema::new(vec![
        Field::new("u", uuid.data_type().clone(), true).with_extension_type(Uuid),
        Field::new("m", map.data_type().clone(), true),
    ]);
    let batch =
        RecordBatch::try_new(Arc::new(schema), vec![Arc::new(uuid), Arc::new(map)]).unwrap();
    let mut file = TestFile::new(unsafe { write_file(vec![batch]) });
    let host = TestHost::new(2);
    unsafe {
        let reader = open_reader(host.runtime(), &mut file, &reader_options(1, None));
        let consumer = run_scan(reader, &scan_options(), None, true);
        vortex_ffi_reader_free(reader);
        let chunks = consumer.chunks.lock().unwrap();
        let cols = &chunks[0].1.columns;
        assert_eq!(cols[0].nulls, [0, 1]);
        assert_eq!(
            cols[0].data[..16],
            [7, 6, 5, 4, 3, 2, 1, 0, 15, 14, 13, 12, 11, 10, 9, 8]
        );
        assert_eq!(cols[0].data[16..], [0; 16]);
        assert_eq!(cols[1].offsets, [2, 2]);
        let entries = &cols[1].children[0].children;
        assert_eq!(entries[0].data, b"onemissing");
        assert_eq!(entries[0].offsets, [3, 10]);
        assert_eq!(entries[1].integers().collect::<Vec<_>>(), [1, 0]);
        assert_eq!(entries[1].nulls, [0, 1]);
    }
}

/// The row index column gets a name no projected column has, so a file with a column called
/// `_row_index` is still readable with row numbers.
#[test]
fn ffi_row_index_column_name_collision() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("_row_index", DataType::Int64, false),
        Field::new("__row_index", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![10, 20, 30])),
            Arc::new(StringArray::from(vec![Some("a"), None, Some("c")])),
        ],
    )
    .expect("valid batch");
    let mut file = TestFile::new(unsafe { write_file(vec![batch]) });

    let host = TestHost::new(2);
    unsafe {
        let reader = open_reader(host.runtime(), &mut file, &reader_options(1, None));
        let first = CString::new("_row_index").expect("valid name");
        let second = CString::new("__row_index").expect("valid name");
        let columns = [first.as_ptr(), second.as_ptr()];
        let mut options = scan_options();
        options.columns = columns.as_ptr();
        options.num_columns = 2;
        options.row_index_column = true;
        let consumer = run_scan(reader, &options, None, true);
        assert_eq!(consumer.rows(), 3);

        let chunks = consumer.chunks.lock().expect("lock");
        let batch = &chunks[0].1;
        let names: Vec<&str> = batch
            .schema
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect();
        assert_eq!(names, ["___row_index", "_row_index", "__row_index"]);
        assert_eq!(batch.columns[0].integers().collect::<Vec<_>>(), [0, 1, 2]);
        assert_eq!(
            batch.columns[1].integers().collect::<Vec<_>>(),
            [10, 20, 30]
        );
        let strings = &batch.columns[2];
        assert_eq!(strings.data, b"ac");
        assert_eq!(strings.offsets, [1, 1, 2]);
        assert_eq!(strings.nulls, [0, 1, 0]);
        drop(chunks);

        vortex_ffi_reader_free(reader);
    }
}

/// The temporal literals: a `vortex.date` / `vortex.timestamp` literal filters the matching
/// rows, only the legal units build, and an expression renders for logging.
#[test]
fn ffi_temporal_literals() {
    let file = unsafe { write_file(vec![temporal_batch()]) };
    let host = TestHost::new(2);
    let mut test_file = TestFile::new(file);
    unsafe {
        let reader = open_reader(host.runtime(), &mut test_file, &reader_options(1, None));

        let date_column_name = CString::new("d").expect("valid name");
        let date_column = vortex_ffi_expr_column(date_column_name.as_ptr(), std::ptr::null_mut());
        let date_literal =
            vortex_ffi_expr_literal_date(FFI_VortexTimeUnit::Days, 15, std::ptr::null_mut());
        assert!(!date_literal.is_null());
        let date_filter = vortex_ffi_expr_compare(
            FFI_VortexComparisonOperator::Gt,
            date_column,
            date_literal,
            std::ptr::null_mut(),
        );
        let mut options = scan_options();
        options.filter = date_filter;
        let consumer = run_scan(reader, &options, None, true);
        assert_eq!(consumer.wait(), None);
        assert_eq!(consumer.rows(), 2);

        let rendered = vortex_ffi_expr_display(date_filter);
        assert!(!rendered.is_null());
        assert!(!CStr::from_ptr(rendered).to_bytes().is_empty());
        vortex_ffi_free_string(rendered);

        vortex_ffi_expr_free(date_filter);
        vortex_ffi_expr_free(date_literal);
        vortex_ffi_expr_free(date_column);

        let ts_column_name = CString::new("ts").expect("valid name");
        let ts_column = vortex_ffi_expr_column(ts_column_name.as_ptr(), std::ptr::null_mut());
        let timezone = CString::new("UTC").expect("valid name");
        let ts_literal = vortex_ffi_expr_literal_timestamp(
            FFI_VortexTimeUnit::Microseconds,
            timezone.as_ptr(),
            2_000_000,
            std::ptr::null_mut(),
        );
        assert!(!ts_literal.is_null());
        let ts_filter = vortex_ffi_expr_compare(
            FFI_VortexComparisonOperator::Lte,
            ts_column,
            ts_literal,
            std::ptr::null_mut(),
        );
        let mut options = scan_options();
        options.filter = ts_filter;
        let consumer = run_scan(reader, &options, None, true);
        assert_eq!(consumer.rows(), 2);
        vortex_ffi_expr_free(ts_filter);
        vortex_ffi_expr_free(ts_literal);
        vortex_ffi_expr_free(ts_column);

        // Values and units that no literal exists for.
        assert!(vortex_ffi_expr_literal_date(
            FFI_VortexTimeUnit::Days,
            i64::from(i32::MAX) + 1,
            std::ptr::null_mut()
        )
        .is_null());
        assert!(
            vortex_ffi_expr_literal_date(FFI_VortexTimeUnit::Seconds, 1, std::ptr::null_mut())
                .is_null()
        );
        assert!(vortex_ffi_expr_literal_timestamp(
            FFI_VortexTimeUnit::Days,
            std::ptr::null(),
            1,
            std::ptr::null_mut()
        )
        .is_null());

        vortex_ffi_reader_free(reader);
    }
}

/// Many splits over several worker threads: every row shows up once, and the scan never gets
/// further ahead than it was allowed to.
#[test]
fn ffi_scan_on_host_threads() {
    let batches: Vec<RecordBatch> = (0..64)
        .map(|batch| {
            let ids: Vec<i64> = (0..10_000).map(|i| batch * 10_000 + i).collect();
            let names: Vec<Option<&str>> = ids.iter().map(|_| Some("x")).collect();
            test_batch(ids, names)
        })
        .collect();
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    let mut file = TestFile::new(unsafe { write_file(batches) });

    let host = TestHost::new(4);
    unsafe {
        let reader = open_reader(
            host.runtime(),
            &mut file,
            &reader_options(4, Some((1 << 20, 4 << 20))),
        );
        let mut options = scan_options();
        options.max_splits_in_flight = 3;
        let consumer = run_scan(reader, &options, None, true);
        assert_eq!(consumer.rows(), total_rows);

        let mut ids: Vec<i64> = consumer
            .chunks
            .lock()
            .expect("lock")
            .iter()
            .flat_map(|(_, batch)| batch.columns[0].integers())
            .collect();
        ids.sort_unstable();
        assert_eq!(ids.len(), total_rows);
        assert!(ids.iter().enumerate().all(|(i, id)| *id == i as i64));

        let indices = consumer.split_indices();
        assert!(indices.len() > 1, "the file must have several splits");
        assert!(indices
            .iter()
            .enumerate()
            .all(|(i, index)| *index == i as u64));

        assert!(
            consumer.max_outstanding.load(Ordering::Relaxed)
                <= options.max_splits_in_flight as usize,
            "{} chunks were outstanding, max_splits_in_flight is {}",
            consumer.max_outstanding.load(Ordering::Relaxed),
            options.max_splits_in_flight
        );

        vortex_ffi_reader_free(reader);
    }
}

/// The row indices of the delivered splits, sorted, after checking that each split has only rows
/// of the range it was delivered with, and that the range is inside one of `buckets`.
fn check_split_rows(consumer: &TestConsumer, bucket_rows: u64, buckets: &[u64]) -> Vec<u64> {
    let split_rows: std::collections::HashMap<u64, std::ops::Range<u64>> = consumer
        .split_rows
        .lock()
        .expect("lock")
        .iter()
        .cloned()
        .collect();
    let mut rows = Vec::new();
    for (split_index, batch) in consumer.chunks.lock().expect("lock").iter() {
        let range = &split_rows[split_index];
        assert!(range.start < range.end, "split {split_index}: {range:?}");
        for bucket in range.start / bucket_rows..=(range.end - 1) / bucket_rows {
            assert!(buckets.contains(&bucket), "split {split_index}: {range:?}");
        }
        for row in batch.columns[0].integers() {
            assert!(
                range.contains(&(row as u64)),
                "row {row} of split {split_index}: {range:?}"
            );
            rows.push(row as u64);
        }
    }
    rows.sort_unstable();
    rows
}

/// A scan with buckets reads the buckets it is given, every row of them once, and delivers each
/// split with the rows it covers - also when the buckets do not follow the chunks of the file.
#[test]
fn ffi_scan_buckets() {
    let batches: Vec<RecordBatch> = (0..64)
        .map(|batch| {
            let ids: Vec<i64> = (0..10_000).map(|i| batch * 10_000 + i).collect();
            let names: Vec<Option<&str>> = ids.iter().map(|_| Some("x")).collect();
            test_batch(ids, names)
        })
        .collect();
    let total_rows = 640_000u64;
    let bucket_rows = 50_000u64;
    let all_buckets: Vec<u64> = (0..13).collect();
    let mut file = TestFile::new(unsafe { write_file(batches) });

    let host = TestHost::new(4);
    unsafe {
        let reader = open_reader(host.runtime(), &mut file, &reader_options(4, None));
        let id = CString::new("id").expect("valid name");
        let columns = [id.as_ptr()];
        let mut options = scan_options();
        options.columns = columns.as_ptr();
        options.num_columns = 1;
        options.row_index_column = true;
        options.bucket_rows = bucket_rows;

        let consumer = run_scan(reader, &options, None, true);
        assert_eq!(consumer.wait(), None);
        let rows = check_split_rows(&consumer, bucket_rows, &all_buckets);
        assert_eq!(rows, (0..total_rows).collect::<Vec<_>>());

        // The runs of buckets cut the splits at their ends.
        let buckets = [1u64, 2, 5, 12];
        options.buckets = buckets.as_ptr();
        options.num_buckets = buckets.len() as u64;
        let consumer = run_scan(reader, &options, None, true);
        assert_eq!(consumer.wait(), None);
        let rows = check_split_rows(&consumer, bucket_rows, &buckets);
        let expected: Vec<u64> = buckets
            .iter()
            .flat_map(|bucket| {
                bucket * bucket_rows..std::cmp::min((bucket + 1) * bucket_rows, total_rows)
            })
            .collect();
        assert_eq!(rows, expected);
        // The split indices stay consecutive over the runs of buckets.
        let indices = consumer.split_indices();
        assert!(indices
            .iter()
            .enumerate()
            .all(|(i, index)| *index == i as u64));

        // Only the splits with rows of the filter deliver rows.
        options.buckets = ptr::null();
        options.num_buckets = 0;
        let column = vortex_ffi_expr_column(id.as_ptr(), std::ptr::null_mut());
        let literal = vortex_ffi_expr_literal_int(
            FFI_VortexPrimitiveType::I64,
            120_000,
            std::ptr::null_mut(),
        );
        let filter = vortex_ffi_expr_compare(
            FFI_VortexComparisonOperator::Lt,
            column,
            literal,
            std::ptr::null_mut(),
        );
        options.filter = filter;
        options.report_empty_splits = false;
        let consumer = run_scan(reader, &options, None, true);
        assert_eq!(consumer.wait(), None);
        let rows = check_split_rows(&consumer, bucket_rows, &all_buckets);
        assert_eq!(rows, (0..120_000).collect::<Vec<_>>());
        let first_rows: Vec<u64> = consumer
            .split_rows
            .lock()
            .expect("lock")
            .iter()
            .map(|(_, range)| range.start)
            .collect();
        assert!(first_rows.iter().all(|&row| row < 120_000));
        vortex_ffi_expr_free(filter);
        vortex_ffi_expr_free(literal);
        vortex_ffi_expr_free(column);
        options.filter = std::ptr::null();

        // Wrong buckets, and buckets with a row range, fail to create the scan.
        let consumer = TestConsumer::new(None);
        let callbacks = consumer.scan_callbacks();
        for buckets in [&[2u64, 1][..], &[1, 1][..], &[13][..]] {
            options.buckets = buckets.as_ptr();
            options.num_buckets = buckets.len() as u64;
            let mut error: *mut c_char = std::ptr::null_mut();
            let scan = vortex_ffi_scan_create(reader, &options, &callbacks, &mut error);
            assert!(scan.is_null());
            assert!(!error.is_null());
            vortex_ffi_free_string(error);
        }
        options.buckets = ptr::null();
        options.num_buckets = 0;
        options.row_range_begin = 10;
        options.row_range_end = 20;
        let mut error: *mut c_char = std::ptr::null_mut();
        let scan = vortex_ffi_scan_create(reader, &options, &callbacks, &mut error);
        assert!(scan.is_null());
        assert!(!error.is_null());
        vortex_ffi_free_string(error);

        vortex_ffi_reader_free(reader);
    }
}

/// A cancelled scan stops without announcing an end.
#[test]
fn ffi_scan_cancel() {
    let batches: Vec<RecordBatch> = (0..32)
        .map(|batch| {
            let ids: Vec<i64> = (0..10_000).map(|i| batch * 10_000 + i).collect();
            let names: Vec<Option<&str>> = ids.iter().map(|_| Some("x")).collect();
            test_batch(ids, names)
        })
        .collect();
    let mut file = TestFile::new(unsafe { write_file(batches) });

    let mut host = TestHost::new(2);
    unsafe {
        let reader = open_reader(
            host.runtime(),
            &mut file,
            &reader_options(2, Some((1 << 20, 4 << 20))),
        );
        let consumer = TestConsumer::new(None);
        let mut options = scan_options();
        options.max_splits_in_flight = 2;
        let scan = start_scan(reader, &options, &consumer);

        std::thread::sleep(std::time::Duration::from_millis(50));
        vortex_ffi_scan_cancel(scan);
        host.stop();
        assert!(
            consumer.finished.lock().expect("lock").is_none(),
            "a cancelled scan must not report its end"
        );
        vortex_ffi_scan_free(scan);
        vortex_ffi_reader_free(reader);
        drop(host);
    }
}

/// One I/O failure takes down every split in the air at once, so nothing is delivered and there
/// is no chunk for the host to release. The driver is stuck waiting on a permit and still has
/// to report.
#[test]
fn ffi_scan_reports_io_error_while_blocked_on_permits() {
    let mut state: u64 = 0x9E3779B97F4A7C15;
    let mut next = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    let batches: Vec<RecordBatch> = (0..32)
        .map(|_| {
            let ids: Vec<i64> = (0..10_000).map(|_| next() as i64).collect();
            let names: Vec<String> = (0..10_000).map(|_| format!("{:016x}", next())).collect();
            test_batch(ids, names.iter().map(|name| Some(name.as_str())).collect())
        })
        .collect();
    let data = unsafe { write_file(batches) };
    assert!(
        data.len() > 1 << 20,
        "test file is only {} bytes",
        data.len()
    );
    let mut file = TestFile::new(data);

    let mut host = TestHost::new(2);
    unsafe {
        let reader = open_reader(
            host.runtime(),
            &mut file,
            &reader_options(2, Some((1 << 20, 4 << 20))),
        );
        file.fail_reads.store(true, Ordering::Relaxed);
        let consumer = TestConsumer::new(None);
        let mut options = scan_options();
        options.max_splits_in_flight = 4;
        let scan = start_scan(reader, &options, &consumer);

        let outcome = consumer.wait_for(std::time::Duration::from_secs(10));
        vortex_ffi_scan_cancel(scan);
        host.stop();
        let error_message = outcome
            .expect("on_finish was never called after an I/O error")
            .expect("the scan must fail");
        assert!(
            error_message.contains("read callback failed"),
            "{error_message}"
        );
        vortex_ffi_scan_free(scan);
        vortex_ffi_reader_free(reader);
    }
}

/// The same standoff from the other side: the consumer rejects everything without cancelling,
/// so no permit ever returns, and the first rejection still has to come out.
#[test]
fn ffi_scan_reports_error_when_every_chunk_is_rejected() {
    let batches: Vec<RecordBatch> = (0..64)
        .map(|batch| {
            let ids: Vec<i64> = (0..10_000).map(|i| batch * 10_000 + i).collect();
            let names: Vec<Option<&str>> = ids.iter().map(|_| Some("x")).collect();
            test_batch(ids, names)
        })
        .collect();
    let mut file = TestFile::new(unsafe { write_file(batches) });

    let mut host = TestHost::new(2);
    unsafe {
        let reader = open_reader(
            host.runtime(),
            &mut file,
            &reader_options(2, Some((1 << 20, 4 << 20))),
        );
        let consumer = TestConsumer::new_failing_all();
        let mut options = scan_options();
        options.max_splits_in_flight = 2;
        let scan = start_scan(reader, &options, &consumer);

        let outcome = consumer.wait_for(std::time::Duration::from_secs(10));
        vortex_ffi_scan_cancel(scan);
        host.stop();
        let error_message = outcome
            .expect("on_finish was never called while every chunk was rejected")
            .expect("the scan must fail");
        assert!(error_message.contains("convert"), "{error_message}");
        vortex_ffi_scan_free(scan);
        vortex_ffi_reader_free(reader);
    }
}

/// Merging turns neighbouring segments into a single call.
#[test]
fn ffi_read_coalescing() {
    let mut state: u64 = 0x9E3779B97F4A7C15;
    let mut next = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    let batches: Vec<RecordBatch> = (0..32)
        .map(|_| {
            let ids: Vec<i64> = (0..10_000).map(|_| next() as i64).collect();
            let names: Vec<String> = (0..10_000).map(|_| format!("{:016x}", next())).collect();
            test_batch(ids, names.iter().map(|name| Some(name.as_str())).collect())
        })
        .collect();
    let data = unsafe { write_file(batches) };
    assert!(
        data.len() > 1 << 20,
        "test file is only {} bytes",
        data.len()
    );

    let reads = |coalesce: Option<(u64, u64)>| -> usize {
        let host = TestHost::new(2);
        let mut file = TestFile::new(data.clone());
        unsafe {
            let reader = open_reader(host.runtime(), &mut file, &reader_options(1, coalesce));
            let consumer = run_scan(reader, &scan_options(), None, true);
            assert_eq!(consumer.rows(), 320_000);
            vortex_ffi_reader_free(reader);
        }
        file.reads()
    };

    let plain = reads(None);
    let coalesced = reads(Some((1 << 20, 4 << 20)));
    assert!(
        coalesced < plain,
        "coalesced {coalesced} reads, plain {plain} reads"
    );
}

/// The footer of an earlier reader opens the file without a read and scans the same rows. A reader
/// opened with a footer and a small file give no footer, and a footer does not open a file too
/// short for its segments.
#[test]
fn ffi_open_with_footer() {
    let batches: Vec<RecordBatch> = (0..8)
        .map(|batch| {
            let ids: Vec<i64> = (0..10_000).map(|i| batch * 10_000 + i).collect();
            let names: Vec<String> = ids.iter().map(|id| format!("{:016x}", id * 7919)).collect();
            test_batch(ids, names.iter().map(|name| Some(name.as_str())).collect())
        })
        .collect();
    let data = unsafe { write_file(batches) };
    let host = TestHost::new(2);
    unsafe {
        let mut file = TestFile::new(data.clone());
        let reader = open_reader(host.runtime(), &mut file, &reader_options(1, None));
        let footer = vortex_ffi_reader_footer(reader);
        assert!(!footer.is_null());
        assert!(vortex_ffi_footer_memory_estimate(footer) > 0);
        vortex_ffi_reader_free(reader);

        let mut file = TestFile::new(data.clone());
        let mut options = reader_options(1, None);
        options.footer = footer;
        let reader = open_reader(host.runtime(), &mut file, &options);
        assert_eq!(file.reads(), 0);
        assert!(vortex_ffi_reader_footer(reader).is_null());
        assert_eq!(vortex_ffi_reader_row_count(reader), 80_000);
        let consumer = run_scan(reader, &scan_options(), None, true);
        assert_eq!(consumer.rows(), 80_000);
        let mut chunks = consumer.chunks.lock().expect("lock");
        chunks.sort_by_key(|(index, _)| *index);
        let ids: Vec<i64> = chunks
            .iter()
            .flat_map(|(_, batch)| batch.columns[0].integers().collect::<Vec<_>>())
            .collect();
        assert_eq!(ids, (0..80_000).collect::<Vec<_>>());
        drop(chunks);
        vortex_ffi_reader_free(reader);

        let mut short_file = TestFile::new(data[..data.len() / 2].to_vec());
        let mut error: *mut c_char = ptr::null_mut();
        let short_reader = vortex_ffi_reader_open(
            host.runtime(),
            short_file.context(),
            read_from_vec,
            short_file.data.len() as u64,
            &options,
            &mut error,
        );
        assert!(short_reader.is_null());
        assert!(!error.is_null());
        vortex_ffi_free_string(error);
        vortex_ffi_footer_free(footer);

        let mut small_file = TestFile::new(write_file(vec![test_batch(
            vec![1, 2, 3],
            vec![None, Some("a"), Some("b")],
        )]));
        let small_reader = open_reader(host.runtime(), &mut small_file, &reader_options(1, None));
        assert!(vortex_ffi_reader_footer(small_reader).is_null());
        vortex_ffi_reader_free(small_reader);
    }
}

/// Nothing in here owns a thread: no reactor and no blocking pool may be left standing.
#[test]
fn ffi_spawns_no_threads() {
    let batches: Vec<RecordBatch> = (0..8)
        .map(|batch| {
            let ids: Vec<i64> = (0..10_000).map(|i| batch * 10_000 + i).collect();
            let names: Vec<Option<&str>> = ids.iter().map(|_| Some("z")).collect();
            test_batch(ids, names)
        })
        .collect();
    {
        let host = TestHost::new(2);
        let mut file = TestFile::new(unsafe {
            write_file_with_options(host.runtime(), batches, ptr::null())
        });
        unsafe {
            let reader = open_reader(
                host.runtime(),
                &mut file,
                &reader_options(2, Some((1 << 20, 4 << 20))),
            );
            let consumer = run_scan(reader, &scan_options(), None, true);
            assert_eq!(consumer.rows(), 80_000);
            vortex_ffi_reader_free(reader);
        }
    }
    let names = thread_names();
    assert!(
        !names
            .iter()
            .any(|name| name.starts_with("async-io") || name.starts_with("blocking")),
        "unexpected library threads: {names:?}"
    );
}

/// A task woken after its runtime is gone is not dropped inside the wake: whoever wakes it can
/// hold a lock that the task's future takes when dropped, as `kanal` does with its channels.
#[test]
fn task_woken_after_runtime_is_gone_is_not_dropped_inside_wake() {
    /// Takes the lock when dropped, and records whether it got it.
    struct LockOnDrop {
        lock: Arc<Mutex<Option<Waker>>>,
        took_lock: Arc<AtomicBool>,
    }

    impl Drop for LockOnDrop {
        fn drop(&mut self) {
            let took_lock = self.lock.try_lock().is_ok();
            self.took_lock.store(took_lock, Ordering::SeqCst);
        }
    }

    let lock: Arc<Mutex<Option<Waker>>> = Arc::new(Mutex::new(None));
    let took_lock = Arc::new(AtomicBool::new(false));
    let runtime = HostRuntime::new(0, None);
    let on_drop = LockOnDrop {
        lock: lock.clone(),
        took_lock: took_lock.clone(),
    };
    let handle = runtime.spawn_on(
        FFI_VortexTaskQueue::CPU,
        futures::future::poll_fn(move |context| {
            *on_drop.lock.lock().expect("not poisoned") = Some(context.waker().clone());
            Poll::<()>::Pending
        })
        .boxed(),
    );
    drop(handle);
    assert_eq!(runtime.run(FFI_VortexTaskQueue::CPU, usize::MAX), 1);
    // The task is idle now, and only its waker keeps it alive.
    drop(runtime);

    {
        let mut waker = lock.lock().expect("not poisoned");
        waker.take().expect("the task was polled").wake();
        // A drop inside `wake` would have found the lock taken.
        assert!(!took_lock.load(Ordering::SeqCst));
    }
    drop_deferred();
    assert!(took_lock.load(Ordering::SeqCst));
}

/// A panic of a task that nothing joins is reported by `vortex_ffi_runtime_run`, not swallowed.
#[test]
fn ffi_runtime_run_reports_panic() {
    unsafe {
        let runtime = vortex_ffi_runtime_new(std::ptr::null_mut(), None);
        let handle = (*runtime).host().spawn_on(
            FFI_VortexTaskQueue::CPU,
            async { panic!("task failure") }.boxed(),
        );
        drop(handle);

        let mut error: *mut c_char = std::ptr::null_mut();
        let result = vortex_ffi_runtime_run(runtime, FFI_VortexTaskQueue::CPU, 0, &mut error);
        assert_eq!(result, -1);
        let message = CStr::from_ptr(error).to_str().expect("utf-8").to_string();
        assert!(message.contains("task failure"), "{message}");
        vortex_ffi_free_string(error);

        vortex_ffi_runtime_free(runtime);
    }
}

/// Without a notification callback the runtime advances on the thread inside the call, so one
/// thread on its own can carry a whole scan.
#[test]
fn ffi_scan_without_host_threads() {
    let batches: Vec<RecordBatch> = (0..8)
        .map(|batch| {
            let ids: Vec<i64> = (0..10_000).map(|i| batch * 10_000 + i).collect();
            let names: Vec<Option<&str>> = ids.iter().map(|_| Some("q")).collect();
            test_batch(ids, names)
        })
        .collect();
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    let mut file = TestFile::new(unsafe { write_file(batches) });

    unsafe {
        let runtime = vortex_ffi_runtime_new(std::ptr::null_mut(), None);
        let reader = open_reader(
            runtime,
            &mut file,
            &reader_options(1, Some((1 << 20, 4 << 20))),
        );
        let consumer = TestConsumer::new(None);
        let mut options = scan_options();
        options.max_splits_in_flight = 2;
        let scan = start_scan(reader, &options, &consumer);

        let mut error: *mut c_char = std::ptr::null_mut();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        while consumer.finished.lock().expect("lock").is_none() {
            let cpu = vortex_ffi_runtime_run(runtime, FFI_VortexTaskQueue::CPU, 4, &mut error);
            let io = vortex_ffi_runtime_run(runtime, FFI_VortexTaskQueue::IO, 4, &mut error);
            assert!(cpu >= 0 && io >= 0, "a task panicked");
            let released = consumer.outstanding.swap(0, Ordering::Relaxed);
            if released > 0 {
                vortex_ffi_scan_release(scan, released as u64);
            }
            assert!(
                std::time::Instant::now() < deadline,
                "the scan did not finish"
            );
        }
        assert_eq!(consumer.wait(), None);
        assert_eq!(consumer.rows(), total_rows);

        vortex_ffi_scan_free(scan);
        vortex_ffi_reader_free(reader);
        vortex_ffi_runtime_free(runtime);
    }
}

/// Sibling scans of one reader would share the read callback and each take the reader's whole
/// `io_concurrency`, so the second one is refused, and freeing the first one gives the slot back.
#[test]
fn ffi_one_scan_per_reader() {
    let batches = vec![test_batch(vec![1, 2, 3], vec![Some("a"), None, Some("c")])];
    let mut file = TestFile::new(unsafe { write_file(batches) });
    let host = TestHost::new(1);
    unsafe {
        let reader = open_reader(host.runtime(), &mut file, &reader_options(1, None));
        let consumer = TestConsumer::new(None);
        let options = scan_options();
        let scan = start_scan(reader, &options, &consumer);

        let mut error: *mut c_char = std::ptr::null_mut();
        let scan_callbacks = consumer.scan_callbacks();
        let second = vortex_ffi_scan_create(reader, &options, &scan_callbacks, &mut error);
        assert!(second.is_null());
        let message = CStr::from_ptr(error).to_str().expect("utf-8").to_string();
        assert!(message.contains("already alive"), "{message}");
        vortex_ffi_free_string(error);

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        loop {
            let released = consumer.outstanding.swap(0, Ordering::Relaxed);
            if released > 0 {
                vortex_ffi_scan_release(scan, released as u64);
            }
            if consumer.finished.lock().expect("lock").is_some() {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "the scan did not finish"
            );
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        consumer.wait();
        vortex_ffi_scan_free(scan);

        // The slot came back, so the reader takes another scan.
        let consumer = run_scan(reader, &options, None, true);
        assert_eq!(consumer.rows(), 3);
        vortex_ffi_reader_free(reader);
    }
}
