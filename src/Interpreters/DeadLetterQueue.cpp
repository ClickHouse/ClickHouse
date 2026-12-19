#include <Interpreters/DeadLetterQueue.h>

#include <base/getFQDNOrHostName.h>
#include <Core/Settings.h>
#include <Common/DateLUTImpl.h>
#include <Common/config_version.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeNullable.h>

namespace DB
{

ColumnsDescription DeadLetterQueueElement::getColumnsDescription()
{
    auto low_cardinality_string = make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>());

    auto table_engine = make_intrusive<DataTypeEnum8>(
        DataTypeEnum8::Values{
            {"Kafka", static_cast<Int8>(StreamType::Kafka)},
            {"RabbitMQ", static_cast<Int8>(StreamType::RabbitMQ)},
        });

    return ColumnsDescription
    {
        {"hostname", low_cardinality_string, "Hostname of the server that consumed the message."},
        {"clickhouse_version", low_cardinality_string, "Version of the ClickHouse server that produced the row."},
        {"system_processor", low_cardinality_string, "CPU architecture of the ClickHouse server that produced the row."},
        {"table_engine", table_engine, "Stream type. Possible values: 'Kafka', 'RabbitMQ'."},
        {"event_date", make_intrusive<DataTypeDate>(), "Message consuming date."},
        {"event_time", make_intrusive<DataTypeDateTime>(), "Message consuming date and time."},
        {"event_time_microseconds", make_intrusive<DataTypeDateTime64>(6), "Query starting time with microseconds precision."},
        {"database", low_cardinality_string, "ClickHouse database Kafka table belongs to."},
        {"table", low_cardinality_string, "ClickHouse table name."},
        {"error", make_intrusive<DataTypeString>(), "Error text."},
        {"raw_message", make_intrusive<DataTypeString>(), "Message body."},

        {"kafka_topic_name", make_intrusive<DataTypeString>(), "Kafka topic name."},
        {"kafka_partition", make_intrusive<DataTypeUInt64>(), "Kafka partition of the topic."},
        {"kafka_offset", make_intrusive<DataTypeUInt64>(), "Kafka offset of the message."},
        {"kafka_key", make_intrusive<DataTypeString>(), "Kafka key of the message."},
        /* 4 */

        {"rabbitmq_exchange_name", make_intrusive<DataTypeString>(), "RabbitMQ exchange name."},
        {"rabbitmq_message_id", make_intrusive<DataTypeString>(), "RabbitMQ message id."},
        {"rabbitmq_message_timestamp", make_intrusive<DataTypeDateTime>(), "RabbitMQ message timestamp."},
        {"rabbitmq_message_redelivered", make_intrusive<DataTypeUInt8>(), "RabbitMQ redelivered flag."},
        {"rabbitmq_message_delivery_tag", make_intrusive<DataTypeUInt64>(), "RabbitMQ delivery tag."},
        {"rabbitmq_channel_id", make_intrusive<DataTypeString>(), "RabbitMQ channel id."},
        /* 10 */

    };
}

namespace
{
struct DetailsVisitor
{
    MutableColumns & columns;
    mutable size_t i;
    std::vector<bool> & explicitly_set;

    DetailsVisitor(MutableColumns & columns_, size_t i_, std::vector<bool> & explicitly_set_)
        : columns(columns_), i(i_), explicitly_set(explicitly_set_)
    {
    }

    void operator()(const DeadLetterQueueElement::KafkaDetails & kafka) const
    {
        explicitly_set[i] = true;
        columns[i]->insertData(kafka.topic_name.data(), kafka.topic_name.size());
        ++i;
        explicitly_set[i] = true;
        columns[i]->insert(kafka.partition);
        ++i;
        explicitly_set[i] = true;
        columns[i]->insert(kafka.offset);
        ++i;
        explicitly_set[i] = true;
        columns[i]->insertData(kafka.key.data(), kafka.key.size());
        ++i;
    }

    void operator()(const DeadLetterQueueElement::RabbitMQDetails & rabbit_mq) const
    {
        i += 4; // skip rows specific for previous details

        explicitly_set[i] = true;
        columns[i]->insertData(rabbit_mq.exchange_name.data(), rabbit_mq.exchange_name.size());
        ++i;
        explicitly_set[i] = true;
        columns[i]->insertData(rabbit_mq.message_id.data(), rabbit_mq.message_id.size());
        ++i;
        explicitly_set[i] = true;
        columns[i]->insert(rabbit_mq.timestamp);
        ++i;
        explicitly_set[i] = true;
        columns[i]->insert(rabbit_mq.redelivered);
        ++i;
        explicitly_set[i] = true;
        columns[i]->insert(rabbit_mq.delivery_tag);
        ++i;
        explicitly_set[i] = true;
        columns[i]->insertData(rabbit_mq.channel_id.data(), rabbit_mq.channel_id.size());
        ++i;
    }
};
}

void DeadLetterQueueElement::appendToBlock(MutableColumns & columns) const
{
    size_t i = 0;

    columns[i]->insert(getFQDNOrHostName());
    ++i;
    columns[i]->insert(VERSION_STRING);
    ++i;
    columns[i]->insert(SYSTEM_PROCESSOR);
    ++i;
    columns[i]->insert(static_cast<Int8>(table_engine));
    ++i;
    columns[i]->insert(DateLUT::instance().toDayNum(event_time).toUnderType());
    ++i;
    columns[i]->insert(event_time);
    ++i;
    columns[i]->insert(event_time_microseconds);
    ++i;

    columns[i]->insertData(database.data(), database.size());
    ++i;
    columns[i]->insertData(table.data(), table.size());
    ++i;
    columns[i]->insertData(error.data(), error.size());
    ++i;

    columns[i]->insertData(raw_message.data(), raw_message.size());
    ++i;

    auto columns_description = getColumnsDescription();
    size_t num_columns = columns_description.size();
    std::vector<bool> explicitly_set(num_columns, false);

    std::visit(DetailsVisitor{columns, i, explicitly_set}, details);

    auto it = explicitly_set.begin();
    it += i; // start from the beginning of details

    for (; it != explicitly_set.end(); ++it)
    {
        if (! *it)
            // not set by a details visitor
            columns[i]->insertDefault();
        i++;
    }
}

NamesAndAliases DeadLetterQueueElement::getNamesAndAliases()
{
    return NamesAndAliases{};
}

}
