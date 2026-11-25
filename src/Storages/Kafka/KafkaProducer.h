#pragma once

#include <Columns/IColumn_fwd.h>
#include <Storages/IMessageProducer.h>
#include <cppkafka/cppkafka.h> // IWYU pragma: keep

#include <Common/CurrentMetrics.h>

namespace CurrentMetrics
{
    extern const Metric KafkaProducers;
}

namespace DB
{
class Block;
using ProducerPtr = std::shared_ptr<cppkafka::Producer>;

class KafkaProducer : public IMessageProducer
{
public:
    KafkaProducer(
        cppkafka::Configuration conf,
        const std::string & topic_,
        std::chrono::milliseconds poll_timeout,
        std::atomic<bool> & shutdown_called_,
        const Block & header,
        bool map_virtual_columns_on_write = false);

    void produce(const String & message, size_t rows_in_message, const Columns & columns, size_t last_row) override;

    void start(const ContextPtr &) override {}
    void finish() override;
    void cancel() noexcept override;

private:
    void throwIfDeliveryFailed();

    CurrentMetrics::Increment metric_increment{CurrentMetrics::KafkaProducers};

    /// Written by the delivery report callback of `producer`, so they must outlive it.
    size_t failed_deliveries = 0;
    cppkafka::Error first_delivery_error;

    ProducerPtr producer;
    const std::string topic;
    const std::chrono::milliseconds timeout;

    std::atomic<bool> & shutdown_called;

    std::optional<size_t> key_column_index;
    std::optional<size_t> timestamp_column_index;
    std::optional<size_t> headers_name_column_index;
    std::optional<size_t> headers_value_column_index;
};

}
