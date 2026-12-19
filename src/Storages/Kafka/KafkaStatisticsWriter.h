#pragma once

#include <Formats/FormatSettings.h>
#include <IO/Operators.h>
#include <IO/WriteHelpers.h>
#include <Storages/Kafka/Clients/PartitionStatistics.h>
#include <Common/DateLUT.h>

#include <algorithm>
#include <optional>
#include <string_view>

namespace DB
{

inline void writeKafkaStatisticsHeader(
    WriteBuffer & out, const String & client_id, UInt64 records_consumed, UInt64 bytes_consumed, UInt64 fetch_requests, UInt64 fetch_errors)
{
    const auto now = std::chrono::system_clock::now();
    out << R"({"name":)";
    writeJSONString(client_id + "#consumer", out, {});
    out << R"(,"client_id":)";
    writeJSONString(client_id, out, {});
    out << R"(,"type":"consumer","ts":)" << timeInMicroseconds(now);
    out << R"(,"time":)" << timeInSeconds(now);
    out << R"(,"rxmsgs":)" << records_consumed;
    out << R"(,"rxmsg_bytes":)" << bytes_consumed;
    out << R"(,"fetch_requests":)" << fetch_requests;
    out << R"(,"fetch_errors":)" << fetch_errors;
}

/// The partitions of each topic must be consecutive.
class KafkaStatisticsTopicsWriter
{
public:
    explicit KafkaStatisticsTopicsWriter(WriteBuffer & out_) : out(out_)
    {
        out << R"(,"topics":{)";
    }

    void writePartition(const Kafka::PartitionStatistics & partition)
    {
        const auto & [topic, id] = partition.partition;
        if (!current_topic || *current_topic != topic)
        {
            if (current_topic)
                out << "}}},";
            current_topic = topic;
            writeJSONString(topic, out, {});
            out << R"(:{"topic":)";
            writeJSONString(topic, out, {});
            out << R"(,"partitions":{)";
        }
        else
            out << "},";

        const Int64 consumed_up_to = std::max(partition.position, partition.committed_offset);
        const Int64 lag = partition.high_watermark >= 0 && consumed_up_to >= 0
            ? std::max<Int64>(0, partition.high_watermark - consumed_up_to)
            : -1;
        out << '"' << id << R"(":{"partition":)" << id;
        out << R"(,"app_offset":)" << partition.position;
        out << R"(,"hi_offset":)" << partition.high_watermark;
        out << R"(,"consumer_lag":)" << lag;
        out << R"(,"leader":)" << partition.leader;
        out << R"(,"fetch_state":")" << (partition.fetch_offset >= 0 ? "active" : "offset-query") << R"(")";
        out << R"(,"next_offset":)" << partition.fetch_offset;
        out << R"(,"committed_offset":)" << partition.committed_offset;
        out << R"(,"lo_offset":)" << partition.log_start_offset;
        out << R"(,"ls_offset":)" << partition.last_stable_offset;
        out << R"(,"fetchq_cnt":)" << partition.records_buffered;
        out << R"(,"rxmsgs":)" << partition.records_consumed;
        out << R"(,"rxbytes":)" << partition.bytes_consumed;
    }

    void finish()
    {
        if (current_topic)
            out << "}}}";
        out << '}';
    }

private:
    WriteBuffer & out;
    std::optional<std::string_view> current_topic;
};

}
