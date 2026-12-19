#include <Interpreters/InternalTextLogsQueue.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypesNumber.h>
#include <Common/DNSResolver.h>
#include <Common/logger_useful.h>

#include <Poco/Message.h>

#include <chrono>


namespace DB
{

InternalTextLogsQueue::InternalTextLogsQueue(size_t max_entries_)
        : ConcurrentBoundedQueue<MutableColumns>(max_entries_),
          max_priority(Poco::Message::Priority::PRIO_INFORMATION) {}

void InternalTextLogsQueue::pushOrDrop(MutableColumns && columns)
{
    /// The unbounded queue never fills, so a blocking push never waits.
    if (maxFill() == UNBOUNDED) [[likely]]
    {
        [[maybe_unused]] bool pushed = emplace(std::move(columns));
        return;
    }

    if (!tryEmplace(/*milliseconds=*/ 0, std::move(columns)))
        dropped_logs.fetch_add(1, std::memory_order_relaxed);
}


Block InternalTextLogsQueue::getSampleBlock()
{
    return Block {
        {make_intrusive<DataTypeDateTime>(), "event_time"},
        {make_intrusive<DataTypeUInt32>(),   "event_time_microseconds"},
        {make_intrusive<DataTypeString>(),   "host_name"},
        {make_intrusive<DataTypeString>(),   "query_id"},
        {make_intrusive<DataTypeUInt64>(),   "thread_id"},
        {make_intrusive<DataTypeInt8>(),     "priority"},
        {make_intrusive<DataTypeString>(),   "source"},
        {make_intrusive<DataTypeString>(),   "text"}
    };
}

MutableColumns InternalTextLogsQueue::getSampleColumns()
{
    static Block sample_block = getSampleBlock();
    return sample_block.cloneEmptyColumns();
}

void InternalTextLogsQueue::pushBlock(Block && log_block)
{
    static Block sample_block = getSampleBlock();

    /// The block is laid out by another server, and the columns of the queue are appended to each other
    /// when they are sent to the client, so even the representation of every column has to be the expected
    /// one. That is why it is not `blocksHaveEqualStructure`, for which a sparse column is equal to an ordinary one.
    if (blocksHaveIdenticalStructure(sample_block, log_block))
        (void)(emplace(log_block.mutateColumns()));
    else
        LOG_WARNING(getLogger("InternalTextLogsQueue"), "Log block have different structure");
}

void InternalTextLogsQueue::pushMessage(int priority, std::string_view source, const String & query_id, const String & text)
{
    MutableColumns columns = getSampleColumns();
    const auto now = std::chrono::system_clock::now().time_since_epoch();

    size_t i = 0;
    columns[i]->insert(static_cast<UInt64>(std::chrono::duration_cast<std::chrono::seconds>(now).count()));
    ++i;
    columns[i]->insert(static_cast<UInt64>(std::chrono::duration_cast<std::chrono::microseconds>(now).count() % 1000000));
    ++i;
    columns[i]->insert(DNSResolver::instance().getHostName());
    ++i;
    columns[i]->insert(query_id);
    ++i;
    columns[i]->insert(static_cast<UInt64>(0)); /// thread_id
    ++i;
    columns[i]->insert(static_cast<Int64>(priority));
    ++i;
    columns[i]->insert(String(source));
    ++i;
    columns[i]->insert(text);
    ++i;

    pushOrDrop(std::move(columns));
}

std::string_view InternalTextLogsQueue::getPriorityName(int priority)
{
    using namespace std::literals;

    /// See Poco::Message::Priority
    static constexpr std::array PRIORITIES =
    {
        "Unknown"sv,
        "Fatal"sv,
        "Critical"sv,
        "Error"sv,
        "Warning"sv,
        "Notice"sv,
        "Information"sv,
        "Debug"sv,
        "Trace"sv,
        "Test"sv,
    };
    return (priority >= 1 && priority < static_cast<int>(PRIORITIES.size())) ? PRIORITIES[priority] : PRIORITIES[0];
}

bool InternalTextLogsQueue::isNeeded(int priority, const String & source) const
{
    bool is_needed = priority <= max_priority;

    if (is_needed && source_regexp)
        is_needed = re2::RE2::PartialMatch(source, *source_regexp);

    return is_needed;
}

void InternalTextLogsQueue::setSourceRegexp(const String & regexp)
{
    source_regexp = std::make_unique<re2::RE2>(regexp);
}

}
