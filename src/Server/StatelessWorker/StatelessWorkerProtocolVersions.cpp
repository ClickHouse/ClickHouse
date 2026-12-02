#include "config.h"

#include <Server/StatelessWorker/StatelessWorkerProtocolVersions.h>

#include <Core/ProtocolDefines.h>
#include <Processors/QueryPlan/QueryPlanStepRegistry.h>
#include <Processors/QueryPlan/RuntimeFilterLookup.h>
#include <Server/DistributedQuery/StreamingExchangeProtocol.h>
#include <Server/StatelessWorker/StatelessWorkerProtocol.h>

#if CLICKHOUSE_CLOUD
#include <Processors/QueryPlan/ReadFromObjectStorageStep.h>
#include <Storages/ObjectStorage/IStorageObjectStorageSerde.h>
#endif

namespace DB
{

StatelessWorkerProtocolVersions getStatelessWorkerProtocolVersions()
{
    using namespace StatelessWorkerProtocol;
    static const std::map<String, UInt64, std::less<>> formats{
        {String{PLAN}, DBMS_QUERY_PLAN_SERIALIZATION_VERSION},
        {String{TASK}, DBMS_DISTRIBUTED_TASK_SERIALIZATION_VERSION},
        {String{NATIVE}, DBMS_DISTRIBUTED_PLAN_NATIVE_REVISION},
        {String{PARALLEL_REPLICAS}, DBMS_DISTRIBUTED_PLAN_READ_BUCKET_MARKS_VERSION},
        {String{EXCHANGE}, StreamingExchangeProtocol::PROTOCOL_VERSION},
        {String{RUNTIME_FILTER_STATE}, RUNTIME_FILTER_STATE_VERSION},
#if CLICKHOUSE_CLOUD
        {String{READ_FROM_OBJECT_STORAGE}, READ_FROM_OBJECT_STORAGE_SERDE_VERSION},
        {String{OBJECT_STORAGE_STATE}, OBJECT_STORAGE_STATE_SERDE_VERSION},
#endif
        {String{CONTROL}, STATELESS_WORKER_CONTROL_PROTOCOL_VERSION},
    };
    /// Read on each call: the steps are registered at server startup.
    return {formats, QueryPlanStepRegistry::instance().getReadableVersions()};
}

}
