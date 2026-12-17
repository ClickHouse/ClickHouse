#pragma once

#include "config.h"

#if USE_VORTEX

#include <Formats/FormatSettings.h>
#include <Processors/Formats/IOutputFormat.h>

#include <atomic>
#include <mutex>

struct FFI_VortexRuntime;
struct FFI_VortexWriter;

namespace DB
{

class FormatEncodingRunner;
using FormatEncodingRunnerPtr = std::shared_ptr<FormatEncodingRunner>;
class ShutdownHelper;
struct VortexWriteContext;

/// Writes Vortex files (https://docs.vortex.dev/) through the Rust bindings in
/// `contrib/vortex-cmake`. Chunks are passed over as Arrow record batches in the C data interface (see
/// `ArrowIPC::exportRecordBatchToC`); the library chooses the
/// encodings and the layout of the file and streams the bytes back through a callback, always on the
/// thread that calls `consume` or `finalize`. With `output_format_vortex_parallel_encoding` that
/// thread shares the compression with the threads of `encoding_runner`.
class VortexBlockOutputFormat final : public IOutputFormat
{
public:
    VortexBlockOutputFormat(
        WriteBuffer & out_, SharedHeader header_, const FormatSettings & format_settings_, FormatEncodingRunnerPtr encoding_runner_);
    ~VortexBlockOutputFormat() override;

    String getName() const override { return "VortexBlockOutputFormat"; }

    /// Called by the library, on any thread, when a task becomes runnable.
    void onNotify() noexcept;

private:
    void consume(Chunk) override;
    void finalizeImpl() override;
    void resetFormatterImpl() override;

    void initWriter();
    /// Run the tasks of `runtime` until none is left. Scheduled once per thread, not per task.
    void runTasks() noexcept;
    void setBackgroundException(std::exception_ptr exception) noexcept;
    void rethrowBackgroundException();

    FormatEncodingRunnerPtr encoding_runner;
    /// Threads inside `runTasks`, the scheduled ones included.
    std::atomic<size_t> running_threads{0};
    /// Lets a scheduled `runTasks` see that this object is destroyed.
    std::shared_ptr<ShutdownHelper> tasks_shutdown;
    /// Null when the thread that writes does all of the work. Outlives every writer created on it.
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
