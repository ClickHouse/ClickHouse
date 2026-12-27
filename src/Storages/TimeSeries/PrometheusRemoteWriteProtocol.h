#pragma once

#include "config.h"
#if USE_PROMETHEUS_PROTOBUFS

#include <Common/Logger_fwd.h>
#include <Interpreters/Context_fwd.h>
#include <Storages/IStorage_fwd.h>
#include <google/protobuf/io/zero_copy_stream.h>


namespace DB
{
class StorageTimeSeries;

/// Helper class to support the prometheus remote write protocol.
/// The labels and samples of a `WriteRequest` are read from the body straight into the block to insert,
/// so that the whole request is never held as protobuf messages.
class PrometheusRemoteWriteProtocol : WithMutableContext
{
public:
    PrometheusRemoteWriteProtocol(StoragePtr time_series_storage_, const ContextMutablePtr & context_);
    ~PrometheusRemoteWriteProtocol();

    /// Reads a `WriteRequest` from `body`. Returns false where `ParsePartialFromZeroCopyStream` would, except on varints
    /// of tags and lengths longer than 5 bytes or 32 bits, which no encoder writes.
    bool parse(google::protobuf::io::ZeroCopyInputStream & body);

    /// Writes what was read.
    void write();

private:
    struct Request;

    std::shared_ptr<StorageTimeSeries> time_series_storage;
    LoggerPtr log;
    std::unique_ptr<Request> request;
};

}

#endif
