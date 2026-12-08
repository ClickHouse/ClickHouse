#pragma once

/// Macros for convenient usage of Poco logger.
#include <unistd.h>
#include <fmt/args.h> // IWYU pragma: keep
#include <Common/MemoryTrackerBlockerInThread.h> // IWYU pragma: keep (used by the macro `LOG_IMPL`)
#include <Common/ProfileEventsLogger.h> // IWYU pragma: keep (used by the macro `LOG_IMPL`)
#include <Common/CurrentThreadHelpers.h> // IWYU pragma: keep (used by the macro `LOG_IMPL`)
#include <Common/Stopwatch.h> // IWYU pragma: keep (used by the macro `LOG_IMPL`)


#include <Poco/Logger.h>
#include <Common/AtomicLogger.h>
#include <Common/IO.h>
#include <Common/Logger.h>
#include <Common/LoggingHelpers.h>

#include <optional>


#define LogToStr(x, y) LogToStrImpl(x, y)
#define LogFrequencyLimiter(x, y) LogFrequencyLimiterImpl(x, y)

using LogSeriesLimiterPtr = std::shared_ptr<LogSeriesLimiter>;

namespace impl
{
    /// A logger that is an lvalue is not copied, the macro works with a reference to it: to copy a `LoggerPtr` is to do
    /// two atomic operations on memory that is shared between threads, and it would be done even if the message is not logged.
    [[maybe_unused]] inline const LoggerPtr & getLoggerHelper(const LoggerPtr & logger) { return logger; }
    /// A temporary logger has to live until the end of the macro, so it is returned by value. These overloads are also
    /// the ones chosen for a type that is only convertible to `LoggerPtr`, because the result of the conversion is a temporary.
    [[maybe_unused]] inline LoggerPtr getLoggerHelper(LoggerPtr && logger) { return std::move(logger); }
    [[maybe_unused]] inline LoggerPtr getLoggerHelper(const LoggerPtr && logger) { return logger; }
    [[maybe_unused]] inline const ::Poco::Logger * getLoggerHelper(const ::Poco::Logger * logger) { return logger; }
    [[maybe_unused]] inline LoggerPtr getLoggerHelper(const DB::AtomicLogger & logger) { return logger.load(); }
    [[maybe_unused]] inline LogToStrImpl getLoggerHelper(LogToStrImpl && logger) { return logger; }
    [[maybe_unused]] inline LogFrequencyLimiterImpl getLoggerHelper(LogFrequencyLimiterImpl && logger) { return logger; }
    [[maybe_unused]] inline LogSeriesLimiterPtr getLoggerHelper(const LogSeriesLimiterPtr & logger) { return logger; }
    [[maybe_unused]] inline LogSeriesLimiter * getLoggerHelper(LogSeriesLimiter & logger) { return &logger; }

    /// The part of the LOG_* macros that does not depend on the place where the macro is used: everything apart from
    /// the check of the level and the evaluation of the arguments. Its methods are not inlined, so this code exists once
    /// in the binary and not at every place that writes to the log.
    class LogMessageWriter
    {
    public:
        /// Starts the stopwatch and counts the message. If there is a channel, also stops accounting the memory to the query:
        /// the memory of the message is freed either in `OwnAsyncSplitChannel::runChannel` (in case of async logging)
        /// or in a system thread for flushing `system.text_log` (in case of sync logging).
        LogMessageWriter(Poco::Message::Priority priority_, bool has_channel);
        ~LogMessageWriter();

        LogMessageWriter(const LogMessageWriter &) = delete;
        LogMessageWriter & operator=(const LogMessageWriter &) = delete;

        void setFormatString(std::string_view format_string_) { format_string = format_string_; }

        /// A message without arguments.
        void setMessage(const char * message_);
        void setMessage(std::string && message_);

        void setPreformatted(const PreformattedMessage & message_);
        void setPreformatted(PreformattedMessage && message_);

        /// Formats the message and every argument, see `formatMessageAndArgs`.
        void format(fmt::string_view fmt_str, fmt::format_args args, size_t num_args);

        /// Sends the message to the channel, which is what `getChannel` of the logger returned.
        /// An exception from the channel is not thrown, it is written to stderr after `message_for_exception`.
        void write(Poco::Channel & channel, const std::string & logger_name, const char * source_file, const char * source_function, int source_line, const char * message_for_exception) noexcept;
        void write(LogFrequencyLimiterImpl & channel, const std::string & logger_name, const char * source_file, const char * source_function, int source_line, const char * message_for_exception) noexcept;
        void write(LogSeriesLimiter & channel, const std::string & logger_name, const char * source_file, const char * source_function, int source_line, const char * message_for_exception) noexcept;
        void write(LogToStrImpl & channel, const std::string & logger_name, const char * source_file, const char * source_function, int source_line, const char * message_for_exception) noexcept;

        /// An allocation has failed while the message was being formatted: writes it to stderr after `message_for_exception`.
        static void onBadAlloc(const char * message_for_exception, const std::bad_alloc & exception) noexcept;

    private:
        template <typename Channel>
        void writeImpl(Channel & channel, const std::string & logger_name, const char * source_file, const char * source_function, int source_line, const char * message_for_exception) noexcept;

        Stopwatch watch;
        std::optional<MemoryTrackerBlockerInThread> block_memory_tracker;
        const Poco::Message::Priority priority;
        std::string_view format_string;
        std::string message;
        std::vector<std::string> format_string_args;
    };
}

#define LOG_IMPL_FIRST_ARG(X, ...) X

/// Copy-paste from contrib/libpq/include/c.h
/// There's no easy way to count the number of arguments without evaluating these arguments...
#define CH_VA_ARGS_NARGS(...) \
    CH_VA_ARGS_NARGS_(__VA_ARGS__, \
                   63,62,61,60,                   \
                   59,58,57,56,55,54,53,52,51,50, \
                   49,48,47,46,45,44,43,42,41,40, \
                   39,38,37,36,35,34,33,32,31,30, \
                   29,28,27,26,25,24,23,22,21,20, \
                   19,18,17,16,15,14,13,12,11,10, \
                   9, 8, 7, 6, 5, 4, 3, 2, 1, 0)
#define CH_VA_ARGS_NARGS_( \
    _01,_02,_03,_04,_05,_06,_07,_08,_09,_10, \
    _11,_12,_13,_14,_15,_16,_17,_18,_19,_20, \
    _21,_22,_23,_24,_25,_26,_27,_28,_29,_30, \
    _31,_32,_33,_34,_35,_36,_37,_38,_39,_40, \
    _41,_42,_43,_44,_45,_46,_47,_48,_49,_50, \
    _51,_52,_53,_54,_55,_56,_57,_58,_59,_60, \
    _61,_62,_63, N, ...) \
    (N)

#define LINE_NUM_AS_STRING_IMPL2(x) #x
#define LINE_NUM_AS_STRING_IMPL(x) LINE_NUM_AS_STRING_IMPL2(x)
#define LINE_NUM_AS_STRING LINE_NUM_AS_STRING_IMPL(__LINE__)
#define MESSAGE_FOR_EXCEPTION_ON_LOGGING "Failed to write a log message: " __FILE__ ":" LINE_NUM_AS_STRING "\n"

/// Logs a message to a specified logger with that level.
/// If more than one argument is provided,
///  the first argument is interpreted as a template with {}-substitutions
///  and the latter arguments are treated as values to substitute.
/// If only one argument is provided, it is treated as a message without substitutions.

constexpr bool constexprContains(std::string_view haystack, std::string_view needle)
{
    return haystack.contains(needle);
}

#define LOG_IMPL_AT(logger, priority, PRIORITY, SOURCE_FILE, SOURCE_FUNCTION, SOURCE_LINE, ...) do                  \
{                                                                                                                   \
    static_assert(!constexprContains(#__VA_ARGS__, "formatWithSecretsOneLine"), "Think twice!");                    \
    static_assert(!constexprContains(#__VA_ARGS__, "formatWithSecretsMultiLine"), "Think twice!");                  \
                                                                                                                    \
    auto && _logger = ::impl::getLoggerHelper(logger);                                                              \
    const bool _is_clients_log = DB::currentThreadHasGroup() && DB::currentThreadLogsLevel() >= (priority);         \
    if (!_is_clients_log && !_logger->is((PRIORITY)))                                                               \
        break;                                                                                                      \
                                                                                                                    \
    auto _channel = _logger->getChannel();                                                                          \
    ::impl::LogMessageWriter _log_message((PRIORITY), _channel != nullptr);                                         \
    if (!_channel)                                                                                                  \
        break;                                                                                                      \
                                                                                                                    \
    constexpr size_t _nargs = CH_VA_ARGS_NARGS(__VA_ARGS__);                                                        \
    using LogTypeInfo = FormatStringTypeInfo<std::decay_t<decltype(LOG_IMPL_FIRST_ARG(__VA_ARGS__))>>;              \
                                                                                                                    \
    try                                                                                                             \
    {                                                                                                               \
        if constexpr (LogTypeInfo::is_static)                                                                       \
        {                                                                                                           \
            formatStringCheckArgsNum(LOG_IMPL_FIRST_ARG(__VA_ARGS__), _nargs - 1);                                  \
            _log_message.setFormatString(ConstexprIfsAreNotIfdefs<LogTypeInfo::is_static>::getStaticFormatString(LOG_IMPL_FIRST_ARG(__VA_ARGS__))); \
        }                                                                                                           \
                                                                                                                    \
        constexpr bool is_preformatted_message = !LogTypeInfo::is_static && LogTypeInfo::has_format;                \
        if constexpr (is_preformatted_message)                                                                      \
        {                                                                                                           \
            static_assert(_nargs == 1 || !is_preformatted_message);                                                 \
            _log_message.setPreformatted(ConstexprIfsAreNotIfdefs<is_preformatted_message>::getPreformatted(LOG_IMPL_FIRST_ARG(__VA_ARGS__))); \
        }                                                                                                           \
        else if constexpr (_nargs == 1)                                                                             \
        {                                                                                                           \
            _log_message.setMessage(firstArg(__VA_ARGS__));                                                         \
        }                                                                                                           \
        else                                                                                                        \
        {                                                                                                           \
            ConstexprIfsAreNotIfdefs<!is_preformatted_message>::formatLogMessage(_log_message, __VA_ARGS__);        \
        }                                                                                                           \
    }                                                                                                               \
    /* We want to propagate all exceptions from arguments evaluation, e.g.                                       */ \
    /* LOG_TRACE(log, "my value is {}", empty_optional.value());                                                 */ \
    /* because we assume that the user code is to be blamed. Still it means that we have to catch errors that were not a user's fault. */ \
    catch (const std::bad_alloc & logger_exception)                                                                 \
    {                                                                                                               \
        ::impl::LogMessageWriter::onBadAlloc(MESSAGE_FOR_EXCEPTION_ON_LOGGING, logger_exception);                   \
    }                                                                                                               \
                                                                                                                    \
    _log_message.write(*_channel, _logger->name(), (SOURCE_FILE), (SOURCE_FUNCTION), (SOURCE_LINE), MESSAGE_FOR_EXCEPTION_ON_LOGGING); \
} while (false)

#define LOG_IMPL(logger, priority, PRIORITY, ...) \
    LOG_IMPL_AT(logger, priority, PRIORITY, __FILE__, __PRETTY_FUNCTION__, __LINE__, __VA_ARGS__)


#define LOG_TEST(logger, ...)    LOG_IMPL(logger, DB::LogsLevel::test, Poco::Message::PRIO_TEST, __VA_ARGS__)
#define LOG_TRACE(logger, ...)   LOG_IMPL(logger, DB::LogsLevel::trace, Poco::Message::PRIO_TRACE, __VA_ARGS__)
#define LOG_DEBUG(logger, ...)   LOG_IMPL(logger, DB::LogsLevel::debug, Poco::Message::PRIO_DEBUG, __VA_ARGS__)
#define LOG_INFO(logger, ...)    LOG_IMPL(logger, DB::LogsLevel::information, Poco::Message::PRIO_INFORMATION, __VA_ARGS__)
#define LOG_WARNING(logger, ...) LOG_IMPL(logger, DB::LogsLevel::warning, Poco::Message::PRIO_WARNING, __VA_ARGS__)
#define LOG_ERROR(logger, ...)   LOG_IMPL(logger, DB::LogsLevel::error, Poco::Message::PRIO_ERROR, __VA_ARGS__)
#define LOG_FATAL(logger, ...)   LOG_IMPL(logger, DB::LogsLevel::error, Poco::Message::PRIO_FATAL, __VA_ARGS__)
