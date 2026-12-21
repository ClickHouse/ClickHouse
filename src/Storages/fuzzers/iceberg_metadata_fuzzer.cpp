#include <Functions/registerFunctions.h>
#include <Interpreters/Context.h>
#include <Parsers/SecretArguments.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/StatelessMetadataFileGetter.h>
#include <Storages/fuzzers/openIcebergMetadata.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/MemoryTracker.h>
#include <Common/ThreadStatus.h>

#include <Poco/Util/MapConfiguration.h>

#include <base/unit.h>


/// The `metadata.json` of an Iceberg table, which a server reads from the object storage of the table when it opens it:
/// the schemas, partition specs, sort orders, snapshots and name mapping. The input is the file.
/// The manifest list of the current snapshot is not read: the steps after it are those for an empty list, which is valid.

namespace DB::ErrorCodes
{
extern const int LOGICAL_ERROR;
}

using namespace DB;

/// No engine is registered, so the secrets of their arguments are shown.
[[maybe_unused]] static const bool secret_arguments_finder_installed
    = (DB::setSecretArgumentsFinder(&DB::NoSecretArgumentsFinder::instance()), true);

namespace
{

ContextMutablePtr context;

}

extern "C" int LLVMFuzzerInitialize(int *, char ***);
extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size);

extern "C" int LLVMFuzzerInitialize(int *, char ***)
{
    static SharedContextHolder shared_context = Context::createShared();
    context = Context::createGlobal(shared_context.get());
    context->makeGlobalContext();
    /// No Poco application provides a configuration here, and the analysis of a key expression reads it.
    context->setConfig(new Poco::Util::MapConfiguration);

    MainThreadStatus::getInstance();

    registerFunctions();
    return 0;
}

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size)
{
    total_memory_tracker.resetCounters();
    total_memory_tracker.setHardLimit(1_GiB);
    CurrentThread::get().memory_tracker.resetCounters();
    CurrentThread::get().memory_tracker.setHardLimit(1_GiB);

    try
    {
        auto opened = Iceberg::openIcebergMetadata(String(reinterpret_cast<const char *>(data), size));
        if (!opened)
            return 0;

        const auto & snapshot = opened->current_snapshot;
        if (snapshot && !snapshot->has(Iceberg::f_manifest_list))
            (void)Iceberg::getEmbeddedManifests(snapshot);

        Iceberg::finishIcebergMetadata(*opened, context);
    }
    catch (...)
    {
        /// Malformed metadata is rejected with an exception. A logical error is a bug of the reader.
        if (getCurrentExceptionCode() == ErrorCodes::LOGICAL_ERROR)
            throw;
    }

    return 0;
}
