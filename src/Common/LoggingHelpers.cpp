#include <Common/DateLUT.h>
#include <Common/DateLUTImpl.h>
#include <Common/LoggingHelpers.h>
#include <Common/SipHash.h>
#include <Common/logger_useful.h>
#include <Common/thread_local_rng.h>

#include <Poco/Channel.h>
#include <Poco/Exception.h>

#include <fmt/format.h>

#include <cstring>
#include <unistd.h>

[[clang::no_destroy]] std::unordered_map<UInt64, std::pair<time_t, size_t>> LogFrequencyLimiterImpl::logged_messages;
time_t LogFrequencyLimiterImpl::last_cleanup = 0;
std::mutex LogFrequencyLimiterImpl::mutex;

void LogFrequencyLimiterImpl::log(Poco::Message && msg)
{
    std::string_view pattern = msg.getFormatString();

    SipHash hash;
    hash.update(logger->name());
    /// Format strings are compile-time constants, so they are uniquely identified by pointer and size
    hash.update(reinterpret_cast<uintptr_t>(pattern.data()));
    hash.update(pattern.size());

    time_t now = time(nullptr);
    size_t skipped_similar_messages = 0;
    bool need_cleanup = false;
    bool need_log = false;

    {
        std::lock_guard lock(mutex);
        need_cleanup = last_cleanup + 300 <= now;
        auto & info = logged_messages[hash.get64()];
        need_log = info.first + min_interval_s <= now;
        if (need_log)
        {
            skipped_similar_messages = info.second;
            info.first = now;
            info.second = 0;
        }
        else
        {
            ++info.second;
        }
    }

    /// We don't need all threads to do cleanup, just randomize
    if (need_cleanup && thread_local_rng() % 100 == 0)
        cleanup();

    /// The message it too frequent, skip it for now
    /// NOTE It's not optimal because we format the message first and only then check if we need to actually write it, see LOG_IMPL macro
    if (!need_log)
        return;

    if (skipped_similar_messages)
        msg.appendText(fmt::format(" (skipped {} similar messages)", skipped_similar_messages));

    if (auto * channel = logger->getChannel())
        channel->log(std::move(msg));
}

void LogFrequencyLimiterImpl::cleanup(time_t too_old_threshold_s)
{
    time_t now = time(nullptr);
    time_t old = now - too_old_threshold_s;
    std::lock_guard lock(mutex);
    std::erase_if(logged_messages, [old](const auto & elem) { return elem.second.first < old; });
    last_cleanup = now;
}


std::mutex LogSeriesLimiter::mutex;
time_t LogSeriesLimiter::last_cleanup = 0;

LogSeriesLimiter::SeriesRecords & LogSeriesLimiter::getSeriesRecords()
{
    static SeriesRecords records;
    return records;
}

LogSeriesLimiter::LogSeriesLimiter(LoggerPtr logger_, size_t allowed_count_, time_t interval_s_)
    : logger(std::move(logger_))
{
    if (allowed_count_ == 0)
    {
        accepted = false;
        return;
    }

    if (interval_s_ == 0)
    {
        accepted = true;
        return;
    }

    time_t now = time(nullptr);
    static const time_t cleanup_delay_s = 600;
    time_t cutoff_time = now - cleanup_delay_s; // entries older than this are stale

    UInt64 name_hash = sipHash64(logger->name().c_str(), logger->name().size());

    std::lock_guard lock(mutex);

    auto & series_records = getSeriesRecords();

    if (last_cleanup < cutoff_time) // will also be triggered when last_cleanup is zero
    {
        std::erase_if(series_records, [cutoff_time](const auto & elem) { return get<0>(elem.second) < cutoff_time; });
        last_cleanup = now;
    }

    auto register_as_first = [&]() TSA_REQUIRES(mutex)
    {
        chassert(allowed_count_ > 0);
        accepted = true;
        series_records[name_hash] = std::make_tuple(now, 1, 1);
    };

    if (!series_records.contains(name_hash))
    {
        register_as_first();
        return;
    }

    auto & [last_time, accepted_count, total_count] = series_records[name_hash];
    if (last_time + interval_s_ <= now)
    {
        debug_message = fmt::format(
            " (LogSeriesLimiter: on interval from {} to {} accepted series {} / {} for the logger {})",
            DateLUT::instance().timeToString(last_time),
            DateLUT::instance().timeToString(now),
            accepted_count,
            total_count,
            logger->name());

        register_as_first();
        return;
    }

    if (accepted_count < allowed_count_)
    {
        accepted = true;
        ++accepted_count;
    }
    ++total_count;
}

LogSeriesLimiter * LogSeriesLimiter::getChannel()
{
    if (!accepted)
        return nullptr;

    return this;
}

void LogSeriesLimiter::log(Poco::Message && message)
{
    if (!accepted)
        return;

    if (!debug_message.empty())
    {
        message.appendText(debug_message);
        debug_message.clear();
    }

    if (auto * channel = logger->getChannel())
        channel->log(std::move(message));
}


namespace impl
{

namespace
{

/// The logger itself has failed, so the only place left to report it is stderr.
void writeToStderr(const char * message_for_exception, std::string_view exception_message) noexcept
{
    (void)::write(STDERR_FILENO, static_cast<const void *>(message_for_exception), strlen(message_for_exception));
    (void)::write(STDERR_FILENO, static_cast<const void *>(exception_message.data()), exception_message.size());
}

}

LogMessageWriter::LogMessageWriter(Poco::Message::Priority priority_, bool has_channel)
    : priority(priority_)
{
    ProfileEvents::incrementForLogMessage(priority);
    if (has_channel)
        block_memory_tracker.emplace(VariableContext::Global);
}

LogMessageWriter::~LogMessageWriter() = default;

void LogMessageWriter::setMessage(const char * message_)
{
    message = message_;
}

void LogMessageWriter::setMessage(std::string && message_)
{
    message = std::move(message_);
}

void LogMessageWriter::setPreformatted(const PreformattedMessage & message_)
{
    message_.apply(message, format_string, format_string_args);
}

void LogMessageWriter::setPreformatted(PreformattedMessage && message_)
{
    std::move(message_).apply(message, format_string, format_string_args);
}

void LogMessageWriter::format(fmt::string_view fmt_str, fmt::format_args args, size_t num_args)
{
    message = formatMessageAndArgs(format_string_args, fmt_str, args, num_args);
}

template <typename Channel>
void LogMessageWriter::writeImpl(
    Channel & channel,
    const std::string & logger_name,
    const char * source_file,
    const char * source_function,
    int source_line,
    const char * message_for_exception) noexcept
{
    try
    {
        Poco::Message poco_message(
            std::string(logger_name), std::move(message), priority, source_file, source_function, source_line, format_string, std::move(format_string_args));
        channel.log(std::move(poco_message));
    }
    catch (const Poco::Exception & logger_exception)
    {
        writeToStderr(message_for_exception, logger_exception.message());
    }
    catch (const std::exception & logger_exception)
    {
        writeToStderr(message_for_exception, logger_exception.what());
    }
    catch (...)
    {
        /// Ok: the exception has no message to show, so only the place of the call is written.
        writeToStderr(message_for_exception, {});
    }

    ProfileEvents::incrementLoggerElapsedNanoseconds(watch.elapsedNanoseconds());
}

void LogMessageWriter::write(Poco::Channel & channel, const std::string & logger_name, const char * source_file, const char * source_function, int source_line, const char * message_for_exception) noexcept
{
    writeImpl(channel, logger_name, source_file, source_function, source_line, message_for_exception);
}

void LogMessageWriter::write(LogFrequencyLimiterImpl & channel, const std::string & logger_name, const char * source_file, const char * source_function, int source_line, const char * message_for_exception) noexcept
{
    writeImpl(channel, logger_name, source_file, source_function, source_line, message_for_exception);
}

void LogMessageWriter::write(LogSeriesLimiter & channel, const std::string & logger_name, const char * source_file, const char * source_function, int source_line, const char * message_for_exception) noexcept
{
    writeImpl(channel, logger_name, source_file, source_function, source_line, message_for_exception);
}

void LogMessageWriter::write(LogToStrImpl & channel, const std::string & logger_name, const char * source_file, const char * source_function, int source_line, const char * message_for_exception) noexcept
{
    writeImpl(channel, logger_name, source_file, source_function, source_line, message_for_exception);
}

void LogMessageWriter::onBadAlloc(const char * message_for_exception, const std::bad_alloc & exception) noexcept
{
    writeToStderr(message_for_exception, exception.what());
}

}
