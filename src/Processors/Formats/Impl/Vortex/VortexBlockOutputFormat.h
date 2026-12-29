#pragma once

#include "config.h"

#if USE_VORTEX

#include <Formats/FormatSettings.h>
#include <Processors/Formats/IOutputFormat.h>

#include <mutex>

struct FFI_VortexRuntime;
struct FFI_VortexWriter;
enum class FFI_VortexTaskQueue;

namespace DB
{

class ThreadPoolCallbackRunnerFast;
struct VortexWriteContext;

/// Writes Vortex files (https://docs.vortex.dev/) through the Rust bindings in
/// `contrib/vortex-cmake`. Chunks are passed over as Arrow record batches in the C data interface (see
/// `ArrowIPC::exportRecordBatchToC`); the library chooses the
/// encodings and the layout of the file and streams the bytes back through a callback, always on the
/// thread that calls `consume` or `finalize`. With `output_format_vortex_parallel_encoding` that
/// thread shares the compression with up to `max_threads - 1` threads of the format parsing pool.
class VortexBlockOutputFormat final : public IOutputFormat
{
public:
    VortexBlockOutputFormat(WriteBuffer & out_, SharedHeader header_, const FormatSettings & format_settings_);
    ~VortexBlockOutputFormat() override;

    String getName() const override { return "VortexBlockOutputFormat"; }

    /// Called by the library, on any thread, when a task becomes runnable.
    void onNotify(FFI_VortexTaskQueue queue) noexcept;

private:
    void consume(Chunk) override;
    void finalizeImpl() override;
    void resetFormatterImpl() override;

    void initWriter();
    void runTask(FFI_VortexTaskQueue queue) noexcept;
    void setBackgroundException(std::exception_ptr exception) noexcept;
    void rethrowBackgroundException();

    /// Runs the tasks of `runtime`, one per notification. Null when the thread that writes does
    /// all of the work.
    std::unique_ptr<ThreadPoolCallbackRunnerFast> runner;
    /// Created together with `runner`, and outlives every writer created on it.
    FFI_VortexRuntime * runtime = nullptr;

    std::mutex background_exception_mutex;
    std::exception_ptr background_exception TSA_GUARDED_BY(background_exception_mutex);

    std::unique_ptr<VortexWriteContext> write_context;
    FFI_VortexWriter * writer = nullptr;

    const FormatSettings format_settings;
    /// The settings the chunks are exported to Arrow with.
    const FormatSettings arrow_format_settings;
};

}

#endif
