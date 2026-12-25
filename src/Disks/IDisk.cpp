#include <base/pathToString.h>
#include <Disks/IDisk.h>
#include <Core/UUID.h>
#include <Disks/FakeDiskTransaction.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/ReadPipeline.h>
#include <IO/WriteBufferFromFileBase.h>
#include <IO/WriteHelpers.h>
#include <IO/copyData.h>
#include <Interpreters/Context.h>
#include <Storages/PartitionCommands.h>
#include <Poco/Logger.h>
#include <Poco/Util/AbstractConfiguration.h>
#include <Common/FailPoint.h>
#include <Common/ThreadPool.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <Common/setThreadName.h>
#include <Common/threadPoolCallbackRunner.h>
#include <boost/algorithm/string.hpp>


namespace CurrentMetrics
{
    extern const Metric IDiskCopierThreads;
    extern const Metric IDiskCopierThreadsActive;
    extern const Metric IDiskCopierThreadsScheduled;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
    extern const int CANNOT_READ_ALL_DATA;
    extern const int FAULT_INJECTED;
}

namespace FailPoints
{
    extern const char disk_fail_access_check[];
}

IDisk::IDisk(const String & name_, const Poco::Util::AbstractConfiguration & config, const String & config_prefix)
    : name(name_)
    , copying_thread_pool(std::make_unique<ThreadPool>(
          CurrentMetrics::IDiskCopierThreads,
          CurrentMetrics::IDiskCopierThreadsActive,
          CurrentMetrics::IDiskCopierThreadsScheduled,
          config.getUInt(config_prefix + ".thread_pool_size", 16)))
{
}

IDisk::IDisk(const String & name_)
    : name(name_)
    , copying_thread_pool(std::make_unique<ThreadPool>(
          CurrentMetrics::IDiskCopierThreads, CurrentMetrics::IDiskCopierThreadsActive, CurrentMetrics::IDiskCopierThreadsScheduled, 16))
{
}

IDisk::~IDisk() = default;

ReservationPtr IDisk::reserveAndGetUnreservedSpace(
    UInt64 bytes, const std::optional<ReservationConstraints> & constraints, std::optional<UInt64> & unreserved_space)
{
    ReservationPtr reservation = constraints ? reserve(bytes, *constraints) : reserve(bytes);
    unreserved_space = reservation ? reservation->getUnreservedSpace() : getUnreservedSpace();
    return reservation;
}

bool IDisk::isDirectoryEmpty(const String & path) const
{
    return !iterateDirectory(path)->isValid();
}

void IDisk::copyFile( /// NOLINT
    const String & from_file_path,
    IDisk & to_disk,
    const String & to_file_path,
    const ReadSettings & read_settings,
    const WriteSettings & write_settings,
    const std::function<void()> & cancellation_hook
    )
{
    LOG_DEBUG(getLogger("IDisk"), "Copying from {} (path: {}) {} to {} (path: {}) {}.",
              getName(), getPath(), from_file_path, to_disk.getName(), to_disk.getPath(), to_file_path);

    auto in = readFile(from_file_path, read_settings);
    auto out = to_disk.writeFile(to_file_path, DBMS_DEFAULT_BUFFER_SIZE, WriteMode::Rewrite, write_settings);
    copyData(*in, *out, cancellation_hook);
    out->finalize();
}

std::unique_ptr<ReadBufferFromFileBase> IDisk::readFile(
    const String & path,
    const ReadSettings & settings,
    std::optional<size_t> read_hint) const
{
    ReadPipeline pipeline;
    prepareRead(path, settings, read_hint, pipeline);
    return pipeline.build();
}

std::unique_ptr<ReadBufferFromFileBase> IDisk::readFileIfExists( /// NOLINT
    const String & path,
    const ReadSettings & settings,
    std::optional<size_t> read_hint) const
{
    if (existsFile(path))
        return readFile(path, settings, read_hint);
    else
        return {};
}

DiskTransactionPtr IDisk::createTransaction()
{
    return std::make_shared<FakeDiskTransaction>(*this);
}

void IDisk::removeSharedFiles(const RemoveBatchRequest & files, bool keep_all_batch_data, const NameSet & file_names_remove_metadata_only)
{
    for (const auto & file : files)
    {
        /// `file.path` is a logical `IDisk` path, `/`-separated on every platform, so take its last component
        /// as a string rather than through `std::filesystem`: on Windows that would decode the name
        /// through the active code page and split it at `\` as well.
        const size_t last_slash = file.path.rfind('/');
        const std::string file_name = last_slash == std::string::npos ? file.path : file.path.substr(last_slash + 1);
        bool keep_file = keep_all_batch_data || file_names_remove_metadata_only.contains(file_name);
        if (file.if_exists)
            removeSharedFileIfExists(file.path, keep_file);
        else
            removeSharedFile(file.path, keep_file);
    }
}

std::unique_ptr<ReadBufferFromFileBase> IDisk::readEncryptedFile(const String &, const ReadSettings &) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "File encryption is not implemented for disk of type {}", getDataSourceDescription().type);
}

std::unique_ptr<WriteBufferFromFileBase> IDisk::writeEncryptedFile(const String &, size_t, WriteMode, const WriteSettings &) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "File encryption is not implemented for disk of type {}", getDataSourceDescription().type);
}

size_t IDisk::getEncryptedFileSize(const String &) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "File encryption is not implemented for disk of type {}", getDataSourceDescription().type);
}

size_t IDisk::getEncryptedFileSize(size_t) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "File encryption is not implemented for disk of type {}", getDataSourceDescription().type);
}

UInt128 IDisk::getEncryptedFileIV(const String &) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "File encryption is not implemented for disk of type {}", getDataSourceDescription().type);
}

static void asyncCopy(
    IDisk & from_disk,
    const String & from_path,
    IDisk & to_disk,
    const String & to_path,
    ThreadPoolCallbackRunnerLocal<void> & runner,
    const ReadSettings & read_settings,
    const WriteSettings & write_settings,
    const std::function<void()> & cancellation_hook)
{
    if (from_disk.existsFile(from_path))
    {
        runner.enqueueAndKeepTrack(
            [&from_disk, from_path, &to_disk, to_path, &read_settings, &write_settings, &cancellation_hook] {
                from_disk.copyFile(
                    from_path, to_disk, to_path, read_settings, write_settings, cancellation_hook);
            });
    }
    else /// Directory
    {
        fs::path dest = pathFromString(to_path);
        to_disk.createDirectories(pathToGenericString(dest));

        /// Calling asyncCopy recursively is fine here. Each call will capture by reference what were already references
        /// dest is an exception, but the lambda above captures `from_path` and `to_path` by value
        for (auto it = from_disk.iterateDirectory(from_path); it->isValid(); it->next())
            asyncCopy(from_disk, it->path(), to_disk, pathToGenericString(dest / pathFromString(it->name())), runner, read_settings, write_settings, cancellation_hook);
    }
}

void IDisk::copyThroughBuffers(
    const String & from_path,
    const std::shared_ptr<IDisk> & to_disk,
    const String & to_path,
    const ReadSettings & read_settings,
    WriteSettings write_settings,
    const std::function<void()> & cancellation_hook)
{
    ThreadPoolCallbackRunnerLocal<void> runner(*copying_thread_pool, ThreadName::ASYNC_COPY);

    /// Disable parallel write. We already copy in parallel.
    /// Avoid high memory usage. See test_s3_zero_copy_ttl/test.py::test_move_and_s3_memory_usage
    write_settings.s3_allow_parallel_part_upload = false;
    write_settings.azure_allow_parallel_part_upload = false;

    /// This will capture by reference, which is fine since we got references ourselves and runner will be destroyed before returning
    asyncCopy(*this, from_path, *to_disk, to_path, runner, read_settings, write_settings, cancellation_hook);

    runner.waitForAllToFinishAndRethrowFirstError();
}


void IDisk::copyDirectoryContent(
    const String & from_dir,
    const std::shared_ptr<IDisk> & to_disk,
    const String & to_dir,
    const ReadSettings & read_settings,
    const WriteSettings & write_settings,
    const std::function<void()> & cancellation_hook)
{
    copyThroughBuffers(from_dir, to_disk, to_dir, read_settings, write_settings, cancellation_hook);
}

void IDisk::truncateFile(const String &, size_t)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Truncate operation is not implemented for disk of type {}", getDataSourceDescription().type);
}

void ISyncGuard::sync()
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Explicit synchronization is not implemented for this guard");
}

SyncGuardPtr IDisk::getDirectorySyncGuard(const String & /* path */) const
{
    return nullptr;
}

void IDisk::startup(bool skip_access_check)
{
    auto component_guard = Coordination::setCurrentComponent("IDisk::startup");

    startupImpl();

    if (!skip_access_check)
    try
    {
        if (isReadOnly())
        {
            LOG_DEBUG(getLogger("IDisk"),
                "Skip access check for disk {} (read-only disk).",
                getName());
        }
        else if (isBroken())
        {
            /// `startupImpl` already logged why. The disk checker, if enabled, clears the flag once the disk recovers.
            LOG_WARNING(getLogger("IDisk"),
                "Skip access check for disk {} (disk is broken).",
                getName());
        }
        else
            checkAccess();
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
        shutdown();
        throw;
    }
}

void IDisk::checkAccess()
{
    fiu_do_on(FailPoints::disk_fail_access_check,
    {
        throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure of the access check of disk {}", name);
    });

    checkAccessImpl(fmt::format("clickhouse_access_check_{}", toString(UUIDHelpers::generateV4())));
}

/// NOTE: should we mark the disk readonly if the write/unlink fails instead of throws?
void IDisk::checkAccessImpl(const String & path)
try
{
    const std::string_view payload("test", 4);
    /// The blobs of the probe file are removed in background, so it must not stay in the filesystem cache.
    auto read_settings = getReadSettings();
    read_settings.enable_filesystem_cache = false;
    auto write_settings = getWriteSettings();
    write_settings.is_initial_access_check = true;
    write_settings.enable_filesystem_cache_on_write_operations = false;

    /// write
    {
        auto file = writeFile(path, std::min<size_t>(DBMS_DEFAULT_BUFFER_SIZE, payload.size()), WriteMode::Rewrite, write_settings);
        file->write(payload.data(), payload.size());
        file->finalize();
        file->sync();
    }

    /// read
    {
        auto file = readFile(path, read_settings);
        String buf(payload.size(), '0');
        file->readStrict(buf.data(), buf.size());
        if (buf != payload)
        {
            throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA,
                "Content of {}::{} does not matches after read ({} vs {})", name, path, buf, payload);
        }
    }

    /// read with offset
    {
        auto file = readFile(path, read_settings);
        auto offset = 2;
        String buf(payload.size() - offset, '0');
        file->seek(offset, 0);
        file->readStrict(buf.data(), buf.size());
        if (buf != payload.substr(offset))
        {
            throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA,
                "Content of {}::{} does not matches after read with offset ({} vs {})", name, path, buf, payload.substr(offset));
        }
    }

    /// check case sensitivity
    {
        std::unique_lock lock(case_sensitivity_check_mutex);
        is_case_insensitive = existsFile(boost::to_upper_copy(path));
        is_case_sensitivity_checked = true;
    }

    /// remove
    removeFile(path);
}
catch (Exception & e)
{
    e.addMessage(fmt::format("While checking access for disk {}", name));
    throw;
}

bool IDisk::isCaseInsensitive()
{
    if (is_case_sensitivity_checked)
        return is_case_insensitive;

    /// For readonly disk we cannot perform the case sensitivity check.
    if (isReadOnly())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Cannot check if filesystem is case insensitive: disk {} is readonly", name);

    std::unique_lock lock(case_sensitivity_check_mutex);
    const String path = fmt::format("clickhouse_case_sensitivity_check_{}", toString(DB::UUIDHelpers::generateV4()));
    try
    {
        createFile(path);
        is_case_insensitive = existsFile(boost::to_upper_copy(path));
        is_case_sensitivity_checked = true;
        removeFile(path);
    }
    catch (Exception & e)
    {
        e.addMessage(fmt::format("While checking case sensitivity for disk {}", name));
        throw;
    }

    return is_case_insensitive;
}

void IDisk::applyNewSettings(const Poco::Util::AbstractConfiguration & config, ContextPtr /*context*/, const String & config_prefix, const DisksMap & /*map*/)
{
    copying_thread_pool->setMaxThreads(config.getInt(config_prefix + ".thread_pool_size", 16));
}

}
