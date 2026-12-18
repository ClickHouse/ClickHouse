#pragma once

#include <Core/LogsLevel.h>
#include <base/defines.h>
#include <base/types.h>
#include <Common/FramePointers.h>
#include <Common/LoggingFormatStringHelpers.h>

#include <atomic>
#include <exception>
#include <memory>
#include <vector>

#include <fmt/format.h>
#include <Poco/Exception.h>

namespace Poco
{
class Channel;
class Logger;
using LoggerPtr = std::shared_ptr<Logger>;
}

using LoggerPtr = std::shared_ptr<Poco::Logger>;
using LoggerRawPtr = Poco::Logger *;
class LogFrequencyLimiterImpl;

namespace DB
{

class AtomicLogger;

/// Query metadata carried by native protocol exceptions after revision negotiation.
struct ExceptionQueryInfo
{
    String query;
    String code_name;
    String query_id;
    /// The class name of the exception (e.g. `DB::NetException`), used only for the JSON exception format over HTTP.
    /// The native protocol carries it in the `Exception` packet itself.
    String name = "DB::Exception";
};

/// Format an exception as a JSON object. If `max_size` is not zero and the object would be larger, the longest of
/// `query`, `formatted_message` and `query_id` are shortened (with a `... (truncated)` suffix) until it fits. The result
/// can still exceed `max_size` only if the other fields (code, names) alone do not fit.
String formatExceptionJSON(
    int code, std::string_view name, const ExceptionQueryInfo & query_info, std::string_view formatted_message, size_t max_size = 0);

/// The class name of the current exception, as the native protocol reports it: `name` of a `DB::Exception`
/// (or of a derived class), and `DB::Exception` for any other exception (it is converted to `DB::Exception`).
const char * getCurrentExceptionName();

/// This flag can be set for testing purposes - to check that no exceptions are thrown.
extern bool terminate_on_any_exception;
extern std::atomic_bool abort_on_logical_error;

class Exception : public Poco::Exception
{
public:
    using Trace = std::vector<void *>;

    Exception()
    {
        if (terminate_on_any_exception)
            std::terminate();
        capture_thread_frame_pointers = getThreadFramePointers();
    }

    Exception(const PreformattedMessage & msg, int code);
    Exception(PreformattedMessage && msg, int code);

    ~Exception() override;

    Exception(const Exception & o)
        : Poco::Exception(o)
    {
        remote = o.remote;
        logged.store(o.logged.load());
        error_index = o.error_index;
        message_format_string = o.message_format_string;
        message_format_string_args = o.message_format_string_args;
        capture_thread_frame_pointers = o.capture_thread_frame_pointers;
        query_info = o.query_info;
    }

    Exception(Exception && o) noexcept
    {
        remote = o.remote;
        logged.store(o.logged.load());
        error_index = o.error_index;
        message_format_string = o.message_format_string;
        message_format_string_args = std::move(o.message_format_string_args);
        capture_thread_frame_pointers = std::move(o.capture_thread_frame_pointers);
        query_info = std::move(o.query_info);
        Poco::Exception::operator=(std::move(o));
    }

    Exception & operator=(const Exception & o)
    {
        if (this != &o)
        {
            remote = o.remote;
            logged.store(o.logged.load());
            error_index = o.error_index;
            message_format_string = o.message_format_string;
            message_format_string_args = o.message_format_string_args;
            capture_thread_frame_pointers = o.capture_thread_frame_pointers;
            query_info = o.query_info;
            Poco::Exception::operator=(o);
        }
        return *this;
    }


    Exception & operator=(Exception && o) noexcept
    {
        if (this != &o)
        {
            remote = o.remote;
            logged.store(o.logged.load());
            error_index = o.error_index;
            message_format_string = o.message_format_string;
            message_format_string_args = std::move(o.message_format_string_args);
            capture_thread_frame_pointers = std::move(o.capture_thread_frame_pointers);
            query_info = std::move(o.query_info);
            Poco::Exception::operator=(std::move(o));
        }
        return *this;
    }

    /// Collect call stacks of all previous jobs' schedulings leading to this thread job's execution
    static thread_local bool enable_job_stack_trace;
    using ThreadFramePointersBase = std::vector<FramePointers>;

    /// If thread is going to use thread_frame_pointers then this initializer should be called at the beginning of a thread function.
    /// It is necessary to force thread_frame_pointers to be initialized - static thread_local members are lazy initializable.
    static void initializeThreadFramePointers()
    {
        [[maybe_unused]] auto &v = thread_frame_pointers;
    }

    static const ThreadFramePointersBase & getThreadFramePointers();
    static void setThreadFramePointers(ThreadFramePointersBase frame_pointers);
    static void clearThreadFramePointers();

    /// Callback for any exception
    static std::function<void(std::string_view format_string, int code, bool remote, const Exception::Trace & trace)> callback;

    /// Prevent exceptions constructed on the current thread from being recorded in `system.errors`
    /// and consequently `system.error_log`.
    /// An exception that leaves the scope must be recorded explicitly with `recordToSystemErrors`.
    /// `recordToSystemErrors` bypasses active suppression and records the exception at most once.
    /// Example:
    ///     try
    ///     {
    ///         SuppressErrorCodesScope scope;
    ///         speculativeOperation();
    ///     }
    ///     catch (Exception & e)
    ///     {
    ///         e.recordToSystemErrors();
    ///         throw;
    ///     }
    class SuppressErrorCodesScope
    {
    public:
        SuppressErrorCodesScope();
        ~SuppressErrorCodesScope();

        SuppressErrorCodesScope(const SuppressErrorCodesScope &) = delete;
        SuppressErrorCodesScope & operator=(const SuppressErrorCodesScope &) = delete;

    private:
        bool previous;
    };

protected:
    static thread_local bool can_use_thread_frame_pointers;
    /// Because of unknown order of static destructor calls,
    /// thread_frame_pointers can already be uninitialized when a different destructor generates an exception.
    /// To prevent such scenarios, a wrapper class is created and a function that will return empty vector
    /// if its destructor is already called
    struct ThreadFramePointers
    {
        ThreadFramePointers();
        ~ThreadFramePointers();

        ThreadFramePointersBase frame_pointers;
    };
    static thread_local ThreadFramePointers thread_frame_pointers;
    static const ThreadFramePointersBase dummy_frame_pointers;

    // Used to remove the sensitive information from exceptions. Both constructors run
    // `SensitiveDataMasker::wipeSensitiveData` on `msg_` when a masker is registered, then hide credentials with
    // `maskSecretsInText`.
    // There is intentionally no constructor that skips the masker - every code path that builds a
    // `MessageMasked` (initial `Exception` construction or `addMessage` extension) must mask consistently,
    // otherwise `query_masking_rules` cannot cover the appended portion (see issue #106441).
    struct MessageMasked
    {
        std::string msg;
        std::string format_string;
        explicit MessageMasked(const std::string & msg_, std::string format_string_);
        explicit MessageMasked(std::string && msg_, std::string format_string_);
    };

    Exception(const MessageMasked & msg_masked, int code, bool remote_);
    Exception(MessageMasked && msg_masked, int code, bool remote_);

    // The implementation of the constructor with a format string and arguments, see `formatMessageAndArgs`.
    struct FormatArgsTag {};
    Exception(FormatArgsTag, int code, std::string_view message_format_string_, fmt::string_view fmt_str, fmt::format_args args, size_t num_args);

    // delegating constructor to mask sensitive information from the message
    Exception(const std::string & msg, int code, std::string format_string = "", bool remote_ = false): Exception(MessageMasked(msg, std::move(format_string)), code, remote_) {}
    Exception(std::string && msg, int code, std::string format_string = "", bool remote_ = false): Exception(MessageMasked(std::move(msg), std::move(format_string)), code, remote_) {}

public:
    /// This creator is for exceptions that should format a message using fmt::format from the variadic ctor Exception(code, fmt, ...),
    /// but were not rewritten yet. It will be removed.
    static Exception createDeprecated(const std::string & msg, int code, bool remote_ = false)
    {
        return Exception(msg, code, "", remote_);
    }

    /// These creators are for messages that were received by network or generated by a third-party library in runtime.
    /// Please use a constructor for all other cases.
    static Exception createRuntime(int code, const String & message) { return Exception(message, code); }
    static Exception createRuntime(int code, String & message) { return Exception(message, code); }
    static Exception createRuntime(int code, String && message) { return Exception(std::move(message), code); }

    // Format message with fmt::format, like the logging functions.
    // The constructor only packs the arguments, and the message is formatted by a constructor that is not a template,
    // so that this code is not repeated for every combination of types of the arguments.
    template <typename... Args>
    Exception(int code, FormatStringHelper<Args...> fmt, Args &&... args)
        : Exception(FormatArgsTag{}, code, fmt.message_format_string, fmt.fmt_str.get(), fmt::make_format_args(args...), sizeof...(Args))
    {
        static_assert((can_be_formatted_twice<Args> && ...));
    }

    struct CreateFromPocoTag {};
    struct CreateFromSTDTag {};

    Exception(CreateFromPocoTag, const Poco::Exception & exc);
    Exception(CreateFromSTDTag, const std::exception & exc);

    Exception * clone() const override { return new Exception(*this); }
    void rethrow() const override { throw *this; } // NOLINT
    const char * name() const noexcept override { return "DB::Exception"; }
    const char * what() const noexcept override { return message().data(); }

    /// Add something to the existing message.
    template <typename... Args>
    void addMessage(fmt::format_string<Args...> format, Args &&... args)
    {
        addMessage(fmt::format(format, std::forward<Args>(args)...));
    }

    void addMessage(const std::string & message)
    {
        // Use the 2-argument `MessageMasked` constructor so the masker is invoked on the appended
        // portion. Without this `query_masking_rules` cannot cover content added via `addMessage`,
        // e.g. the `(in file/uri ...)` suffix in `IInputFormat::generate` for jdbc/odbc table functions
        // can leak connection strings (issue #106441).
        addMessage(MessageMasked(message, ""));
    }

    void addMessage(const MessageMasked & msg_masked);

    void setQueryInfo(std::shared_ptr<const ExceptionQueryInfo> info)
    {
        query_info = std::move(info);
    }

    const ExceptionQueryInfo * getQueryInfo() const
    {
        return query_info.get();
    }

    /// Used to distinguish local exceptions from the one that was received from remote node.
    void setRemoteException(bool remote_ = true) { remote = remote_; }
    bool isRemoteException() const { return remote; }

    std::string getStackTraceString() const;
    /// Used for system.errors
    Trace getStackFramePointers() const;

    std::string_view tryGetMessageFormatString() const { return message_format_string; }

    std::vector<std::string> getMessageFormatStringArgs() const { return message_format_string_args; }

    /// Record an exception that was constructed under `SuppressErrorCodesScope` but will be propagated.
    /// This method bypasses active suppression and is idempotent.
    void recordToSystemErrors();

    void markAsLogged() { logged.store(true, std::memory_order_relaxed); }

    /// Indicates if the error code triggers alerts in ClickHouse Cloud
    bool isErrorCodeImportant() const;

private:
    enum class ErrorIndexState : size_t
    {
        NotRecorded = static_cast<size_t>(-1),
        Suppressed = static_cast<size_t>(-2),
    };

    static size_t handleErrorCode(
        const std::string & msg, std::string_view format_string, int code, bool remote, const Trace & trace);

    std::shared_ptr<const ExceptionQueryInfo> query_info;
    bool remote = false;
    std::atomic<bool> logged = false;

    /// Number of this error among errors with the same code and `remote` flag, or why it has no index.
    size_t error_index = static_cast<size_t>(ErrorIndexState::NotRecorded);

    const char * className() const noexcept override { return "DB::Exception"; }

protected:
    std::string_view message_format_string;
    std::vector<std::string> message_format_string_args;
    /// Local copy of static per-thread thread_frame_pointers, should be mutable to be unpoisoned on printout
    mutable std::vector<FramePointers> capture_thread_frame_pointers;
};

/// Most common exception constructor (just a string). Forward declare to avoid many unnecessary instantiations
extern template Exception::Exception(int, FormatStringHelperImpl<>);

[[noreturn]] void abortOnFailedAssertion(const String & description, std::string_view format_string, void * const * trace, size_t trace_offset, size_t trace_size);
[[noreturn]] void abortOnFailedAssertion(const String & description);

std::string getExceptionStackTraceString(const std::exception & e);
std::string getExceptionStackTraceString(std::exception_ptr e);


/// An exception to use in unit tests to test interfaces.
/// It is distinguished from others, so it does not have to be logged.
class TestException : public Exception
{
public:
    using Exception::Exception;
};


using Exceptions = std::vector<std::exception_ptr>;

/** Try to write an exception to the log (and forget about it).
  * Can be used in destructors in the catch-all block.
  */
/// TODO: Logger leak constexpr overload
void tryLogCurrentException(const char * log_name, const std::string & start_of_message = "", LogsLevel level = LogsLevel::error);
void tryLogCurrentException(Poco::Logger * logger, const std::string & start_of_message = "", LogsLevel level = LogsLevel::error);
void tryLogCurrentException(LoggerPtr logger, const std::string & start_of_message = "", LogsLevel level = LogsLevel::error);
void tryLogCurrentException(const AtomicLogger & logger, const std::string & start_of_message = "", LogsLevel level = LogsLevel::error);
void tryLogCurrentException(LogFrequencyLimiterImpl && logger, const std::string & start_of_message = "", LogsLevel level = LogsLevel::error);


/** Prints current exception in canonical format.
  * with_stacktrace - prints stack trace for DB::Exception.
  * check_embedded_stacktrace - if DB::Exception has embedded stacktrace then
  *  only this stack trace will be printed.
  * with_extra_info - add information about the filesystem in case of "No space left on device" and similar.
  * Returns an empty message when no exception is being handled.
  */
std::string getCurrentExceptionMessage(
    bool with_stacktrace,
    bool check_embedded_stacktrace = false,
    bool with_extra_info = true,
    bool with_version = true);
PreformattedMessage getCurrentExceptionMessageAndPattern(
    bool with_stacktrace,
    bool check_embedded_stacktrace = false,
    bool with_extra_info = true,
    bool with_version = true);

/// Returns error code from ErrorCodes; `OK` when no exception is being handled.
int getCurrentExceptionCode();
int getExceptionErrorCode(std::exception_ptr e);

/// Returns string containing extra diagnostic info for specific exceptions (like "no space left on device" and "memory limit exceeded")
std::string getExtraExceptionInfo(const std::exception & e);

/// An execution status of any piece of code, contains return code and optional error
struct ExecutionStatus
{
    int code = 0;
    std::string message;

    ExecutionStatus() = default;

    explicit ExecutionStatus(int return_code, const std::string & exception_message = "")
    : code(return_code), message(exception_message) {}

    static ExecutionStatus fromCurrentException(const std::string & start_of_message = "", bool with_stacktrace = false, bool with_version = true);

    static ExecutionStatus fromText(const std::string & data);

    [[nodiscard]] std::string serializeText() const;

    void deserializeText(const std::string & data);

    bool tryDeserializeText(const std::string & data);
};

/// TODO: Logger leak constexpr overload
void tryLogException(std::exception_ptr e, const char * log_name, const std::string & start_of_message = "");
void tryLogException(std::exception_ptr e, LoggerPtr logger, const std::string & start_of_message = "", LogsLevel level = LogsLevel::error);
void tryLogException(std::exception_ptr e, const AtomicLogger & logger, const std::string & start_of_message = "");

std::string getExceptionMessage(const Exception & e, bool with_stacktrace, bool check_embedded_stacktrace = false);
std::string getExceptionMessageForLogging(Exception & e, bool with_stacktrace, bool check_embedded_stacktrace = false);
PreformattedMessage getExceptionMessageAndPattern(const Exception & e, bool with_stacktrace, bool check_embedded_stacktrace = false);
std::string getExceptionMessage(std::exception_ptr e, bool with_stacktrace, bool check_embedded_stacktrace = false);


template <typename T>
requires std::is_pointer_v<T>
T current_exception_cast()
{
    try
    {
        throw;
    }
    catch (std::remove_pointer_t<T> & concrete)
    {
        return &concrete;
    }
    catch (...) // Ok: exception does not match the requested type
    {
        return nullptr;
    }
}

/// Return copy of a current exception if it is a Poco::Exception (DB::Exception), since this exception is mutable, and returning reference is unsafe.
/// And a reference otherwise.
std::exception_ptr copyMutableException(std::exception_ptr ptr);

}
