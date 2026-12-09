//! Writing a file through the caller's write callback.

use std::ffi::{c_char, c_void};
use std::sync::Arc;

use arrow_array::ffi::{from_ffi, FFI_ArrowArray, FFI_ArrowSchema};
use arrow_array::{RecordBatch, StructArray};
use arrow_schema::{Schema, SchemaRef};
use vortex::arrow::ArrowSessionExt;
use vortex::compressor::BtrBlocksCompressorBuilder;
use vortex::dtype::FieldPath;
use vortex::file::{WriteOptionsSessionExt, WriteStrategyBuilder};
use vortex::io::{IoBuf, VortexWrite};
use vortex::session::VortexSession;

use crate::ffi_wrap;
use crate::runtime::{DropDeferredOnExit, HostRuntime};
use crate::session::shared_session;

/// Consumes `length` bytes of the file being written. Returns zero on success.
pub type FFI_VortexWriteCallback =
    unsafe extern "C" fn(context: *mut c_void, data: *const u8, length: u64) -> i32;

pub struct FFI_VortexWriter {
    session: VortexSession,
    runtime: Arc<HostRuntime>,
    schema: SchemaRef,
    writer: Option<vortex::file::Writer<'static>>,
}

/// A `VortexWrite` on top of the caller's write callback. Writing never leaves the calling thread,
/// so the callback only ever runs from inside an FFI call.
struct CallbackWriter {
    context: usize,
    write: FFI_VortexWriteCallback,
}

impl VortexWrite for CallbackWriter {
    fn write_all<B: IoBuf>(
        &mut self,
        buffer: B,
    ) -> impl std::future::Future<Output = std::io::Result<B>> {
        let slice = buffer.as_slice();
        let result = unsafe {
            (self.write)(
                self.context as *mut c_void,
                slice.as_ptr(),
                slice.len() as u64,
            )
        };
        std::future::ready(if result == 0 {
            Ok(buffer)
        } else {
            Err(std::io::Error::other("ClickHouse write callback failed"))
        })
    }

    fn flush(&mut self) -> impl std::future::Future<Output = std::io::Result<()>> {
        std::future::ready(Ok(()))
    }

    fn shutdown(&mut self) -> impl std::future::Future<Output = std::io::Result<()>> {
        std::future::ready(Ok(()))
    }
}

/// Zero-initialize for the default compression.
#[derive(Default)]
#[repr(C)]
pub struct FFI_VortexWriterOptions {
    /// Compress with the compact preset of the BtrBlocks compressor, which adds Zstd for strings and
    /// binary and Pco for numbers to the default schemes. The files are smaller, and slower to write
    /// and to decode.
    pub compact: bool,
    /// Schema indices of fields using the opposite preset, borrowed during writer creation.
    pub override_columns: *const usize,
    pub override_count: usize,
}

fn write_strategy_builder(session: &VortexSession, compact: bool) -> WriteStrategyBuilder {
    let builder = WriteStrategyBuilder::from_session(session);
    if compact {
        builder.with_btrblocks_builder(
            BtrBlocksCompressorBuilder::from_session(session).with_compact(),
        )
    } else {
        builder
    }
}

/// Creates a writer for a file with the given schema, which it consumes. The bytes are sent to
/// `write` with the given `context`; `options` may be null. It drives a runtime of its own on the
/// calling thread, so writing needs no threads from the caller. Returns null on failure.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_writer_create(
    context: *mut c_void,
    write: FFI_VortexWriteCallback,
    schema: *mut FFI_ArrowSchema,
    options: *const FFI_VortexWriterOptions,
    error: *mut *mut c_char,
) -> *mut FFI_VortexWriter {
    unsafe {
        ffi_wrap(error, std::ptr::null_mut(), || {
            let ffi_schema = std::ptr::read(schema);
            let arrow_schema = Schema::try_from(&ffi_schema).map_err(|e| e.to_string())?;
            let runtime = HostRuntime::new(0, None);
            let _enter = runtime.enter();
            let session = shared_session();
            let dtype = session
                .arrow()
                .from_arrow_schema(&arrow_schema)
                .map_err(|e| e.to_string())?;
            let sink = CallbackWriter {
                context: context as usize,
                write,
            };
            let mut write_options = session.write_options();
            if let Some(options) = options
                .as_ref()
                .filter(|o| o.compact || o.override_count != 0)
            {
                let mut builder = write_strategy_builder(&session, options.compact);
                if options.override_count != 0 {
                    let strategy = write_strategy_builder(&session, !options.compact).build();
                    for &index in
                        std::slice::from_raw_parts(options.override_columns, options.override_count)
                    {
                        let field = arrow_schema.fields().get(index).ok_or_else(|| {
                            format!("Invalid Vortex compression override column index {index}")
                        })?;
                        builder = builder.with_field_writer(
                            FieldPath::from_name(field.name().as_str()),
                            Arc::clone(&strategy),
                        );
                    }
                }
                write_options = write_options.with_strategy(builder.build());
            }
            let writer = write_options.writer(sink, dtype);
            Ok(Box::into_raw(Box::new(FFI_VortexWriter {
                session,
                runtime,
                schema: Arc::new(arrow_schema),
                writer: Some(writer),
            })))
        })
    }
}

/// Appends one record batch, which it consumes, in the schema the writer was created with.
/// Returns zero on success.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_writer_write(
    writer: *mut FFI_VortexWriter,
    array: *mut FFI_ArrowArray,
    schema: *mut FFI_ArrowSchema,
    error: *mut *mut c_char,
) -> i32 {
    unsafe {
        ffi_wrap(error, -1, || {
            let writer = &mut *writer;
            let ffi_array = std::ptr::read(array);
            let ffi_schema = std::ptr::read(schema);
            let data = from_ffi(ffi_array, &ffi_schema).map_err(|e| e.to_string())?;
            let batch = RecordBatch::from(StructArray::from(data));
            let chunk = writer
                .session
                .arrow()
                .from_arrow_record_batch(batch, &writer.schema)
                .map_err(|e| e.to_string())?;
            let vortex_writer = writer
                .writer
                .as_mut()
                .ok_or_else(|| "writer is already finished".to_string())?;
            writer
                .runtime
                .block_on(vortex_writer.push(chunk))
                .map_err(|e| e.to_string())?;
            Ok(0)
        })
    }
}

/// Flushes the remaining data and writes the file footer. Must be called exactly once, before
/// freeing the writer. Returns zero on success.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_writer_finish(
    writer: *mut FFI_VortexWriter,
    error: *mut *mut c_char,
) -> i32 {
    unsafe {
        ffi_wrap(error, -1, || {
            let writer = &mut *writer;
            let vortex_writer = writer
                .writer
                .take()
                .ok_or_else(|| "writer is already finished".to_string())?;
            writer
                .runtime
                .block_on(vortex_writer.finish())
                .map_err(|e| e.to_string())?;
            Ok(0)
        })
    }
}

/// Frees the writer. Without a preceding `vortex_ffi_writer_finish` the file is left incomplete.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_writer_free(writer: *mut FFI_VortexWriter) {
    if !writer.is_null() {
        let _drop_deferred = DropDeferredOnExit;
        unsafe { drop(Box::from_raw(writer)) };
    }
}
