#include <Server/GRPCServer.h>
#include <condition_variable>
#include <deque>
#include <list>
#include <limits>
#include <memory>
#include <Poco/Net/SocketAddress.h>
#if USE_GRPC

#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Common/CurrentThread.h>
#include <Common/FailPoint.h>
#include <Common/QueryScope.h>
#include <Common/DateLUTImpl.h>
#include <Common/SettingsChanges.h>
#include <Common/setThreadName.h>
#include <Common/Stopwatch.h>
#include <Common/ThreadPool.h>
#include <Common/ThreadStatus.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/saturatedDuration.h>
#include <Core/ServerSettings.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeFactory.h>
#include <QueryPipeline/ProfileInfo.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/InternalTextLogsQueue.h>
#include <Interpreters/executeQuery.h>
#include <Interpreters/InterpreterSetQuery.h>
#include <Interpreters/Session.h>
#include <IO/CompressionMethod.h>
#include <IO/ConcatReadBuffer.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <Parsers/parseQuery.h>
#include <Parsers/ASTIdentifier_fwd.h>
#include <Parsers/ASTInsertQuery.h>
#include <Parsers/ASTQueryWithOutput.h>
#include <Parsers/ParserQuery.h>
#include <Processors/Executors/PullingAsyncPipelineExecutor.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <Processors/Executors/PushingPipelineExecutor.h>
#include <Processors/Executors/CompletedPipelineExecutor.h>
#include <Processors/Formats/IInputFormat.h>
#include <Processors/Formats/IOutputFormat.h>
#include <Processors/Sinks/SinkToStorage.h>
#include <Processors/Sinks/EmptySink.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <QueryPipeline/QueryPipeline.h>
#include <Server/IServer.h>
#include <Server/TCPServer.h>
#include <Storages/IStorage.h>
#include <Poco/FileStream.h>
#include <Poco/StreamCopier.h>
#include <Poco/Util/LayeredConfiguration.h>
#include <base/range.h>
#include <base/scope_guard.h>
#include <Common/logger_useful.h>

#include <absl/base/log_severity.h>
#include <absl/log/globals.h>
#include <absl/log/initialize.h>

#include <grpc++/security/server_credentials.h>
#include <grpc++/server.h>
#include <grpc++/server_builder.h>


using GRPCService = clickhouse::grpc::ClickHouse::AsyncService;
using GRPCQueryInfo = clickhouse::grpc::QueryInfo;
using GRPCResult = clickhouse::grpc::Result;
using GRPCException = clickhouse::grpc::Exception;
using GRPCProgress = clickhouse::grpc::Progress;
using GRPCObsoleteTransportCompression = clickhouse::grpc::ObsoleteTransportCompression;

namespace DB
{
namespace Setting
{
    extern const SettingsBool allow_settings_after_format_in_insert;
    extern const SettingsBool calculate_text_stack_trace;
    extern const SettingsString format;
    extern const SettingsString input_format;
    extern const SettingsString output_format;
    extern const SettingsUInt64 interactive_delay;
    extern const SettingsMaxThreads max_generic_compression_threads;
    extern const SettingsLogsLevel send_logs_level;
    extern const SettingsString send_logs_source_regexp;
    extern const SettingsNonZeroUInt64 max_insert_block_size;
    extern const SettingsUInt64 max_insert_block_size_bytes;
    extern const SettingsUInt64 min_insert_block_size_rows;
    extern const SettingsUInt64 min_insert_block_size_bytes;
    extern const SettingsUInt64 max_parser_backtracks;
    extern const SettingsUInt64 max_parser_depth;
    extern const SettingsUInt64 max_query_size;
    extern const SettingsBool throw_if_no_data_to_insert;
    extern const SettingsBool use_concurrency_control;
    extern const SettingsSnappyMode snappy_mode;
}

namespace ServerSetting
{
    extern const ServerSettingsString default_session_user;
    extern const ServerSettingsUInt64 handshake_timeout_milliseconds;
    extern const ServerSettingsUInt32 listen_backlog;
}

namespace FailPoints
{
    /// Throws once when the thread of an accepted gRPC call is started.
    extern const char grpc_server_fail_to_start_call[];
    /// Throws once when the gRPC server requests the next call after accepting one.
    extern const char grpc_server_fail_to_rearm_accept[];
}

namespace ErrorCodes
{
    extern const int AUTHENTICATION_FAILED;
    extern const int FAULT_INJECTED;
    extern const int INVALID_CONFIG_PARAMETER;
    extern const int INVALID_GRPC_QUERY_INFO;
    extern const int INVALID_SESSION_TIMEOUT;
    extern const int LOGICAL_ERROR;
    extern const int NETWORK_ERROR;
    extern const int NO_DATA_TO_INSERT;
    extern const int QUERY_WAS_CANCELLED;
    extern const int BAD_REQUEST_PARAMETER;
    extern const int CANNOT_SCHEDULE_TASK;
    extern const int TIMEOUT_EXCEEDED;
}

namespace FailPoints
{
    extern const char grpc_call_start_thread_fail[];
}

namespace
{
    /// gRPC logging is disabled because its messages sometimes contain memory addresses
    /// (e.g. `grpc_call_start_batch(call=0x...)`): there is no log sink, and nothing goes to stderr.
    void initGRPCLogging()
    {
        static std::once_flag once_flag;
        std::call_once(once_flag, []
        {
            absl::SetStderrThreshold(absl::LogSeverityAtLeast::kInfinity);
            absl::InitializeLog();
            absl::SetStderrThreshold(absl::LogSeverityAtLeast::kInfinity);
            absl::SetMinLogLevel(absl::LogSeverityAtLeast::kInfinity);
            absl::SetVLogLevel("*grpc*/*", -1);
        });
    }

    /// Gets file's contents as a string, throws an exception if failed.
    String readFile(const String & filepath)
    {
        Poco::FileInputStream ifs(filepath);
        String res;
        Poco::StreamCopier::copyToString(ifs, res);
        return res;
    }

    /// Makes credentials based on the server config.
    std::shared_ptr<grpc::ServerCredentials> makeCredentials(const Poco::Util::AbstractConfiguration & config)
    {
        if (config.getBool("grpc.enable_ssl", false))
        {
            grpc::SslServerCredentialsOptions options;
            grpc::SslServerCredentialsOptions::PemKeyCertPair key_cert_pair;
            key_cert_pair.private_key = readFile(config.getString("grpc.ssl_key_file"));
            key_cert_pair.cert_chain = readFile(config.getString("grpc.ssl_cert_file"));
            options.pem_key_cert_pairs.emplace_back(std::move(key_cert_pair));
            if (config.getBool("grpc.ssl_require_client_auth", false))
            {
                options.client_certificate_request = GRPC_SSL_REQUEST_AND_REQUIRE_CLIENT_CERTIFICATE_AND_VERIFY;
                if (config.has("grpc.ssl_ca_cert_file"))
                    options.pem_root_certs = readFile(config.getString("grpc.ssl_ca_cert_file"));
            }
            return grpc::SslServerCredentials(options);
        }
        return grpc::InsecureServerCredentials();
    }

    /// Transport compression makes gRPC library to compress packed Result messages before sending them through network.
    struct TransportCompression
    {
        grpc_compression_algorithm algorithm;
        grpc_compression_level level;

        /// Extracts the settings of transport compression from a query info if possible.
        static std::optional<TransportCompression> fromQueryInfo(const GRPCQueryInfo & query_info)
        {
            TransportCompression res{};
            if (!query_info.transport_compression_type().empty())
            {
                res.setAlgorithm(query_info.transport_compression_type(), ErrorCodes::INVALID_GRPC_QUERY_INFO);
                res.setLevel(query_info.transport_compression_level(), ErrorCodes::INVALID_GRPC_QUERY_INFO);
                return res;
            }

            if (query_info.has_obsolete_result_compression())
            {
                switch (query_info.obsolete_result_compression().algorithm())
                {
                    case GRPCObsoleteTransportCompression::NO_COMPRESSION: res.algorithm = GRPC_COMPRESS_NONE; break;
                    case GRPCObsoleteTransportCompression::DEFLATE: res.algorithm = GRPC_COMPRESS_DEFLATE; break;
                    case GRPCObsoleteTransportCompression::GZIP: res.algorithm = GRPC_COMPRESS_GZIP; break;
                    case GRPCObsoleteTransportCompression::STREAM_GZIP: throw Exception(ErrorCodes::INVALID_GRPC_QUERY_INFO, "STREAM_GZIP is no longer supported"); /// was flagged experimental in gRPC, removed as per v1.44
                    default: throw Exception(ErrorCodes::INVALID_GRPC_QUERY_INFO, "Unknown compression algorithm: {}", GRPCObsoleteTransportCompression::CompressionAlgorithm_Name(query_info.obsolete_result_compression().algorithm()));
                }

                switch (query_info.obsolete_result_compression().level())
                {
                    case GRPCObsoleteTransportCompression::COMPRESSION_NONE: res.level = GRPC_COMPRESS_LEVEL_NONE; break;
                    case GRPCObsoleteTransportCompression::COMPRESSION_LOW: res.level = GRPC_COMPRESS_LEVEL_LOW; break;
                    case GRPCObsoleteTransportCompression::COMPRESSION_MEDIUM: res.level = GRPC_COMPRESS_LEVEL_MED; break;
                    case GRPCObsoleteTransportCompression::COMPRESSION_HIGH: res.level = GRPC_COMPRESS_LEVEL_HIGH; break;
                    default: throw Exception(ErrorCodes::INVALID_GRPC_QUERY_INFO, "Unknown compression level: {}", GRPCObsoleteTransportCompression::CompressionLevel_Name(query_info.obsolete_result_compression().level()));
                }
                return res;
            }

            return std::nullopt;
        }

        /// Extracts the settings of transport compression from the server configuration.
        static TransportCompression fromConfiguration(const Poco::Util::AbstractConfiguration & config)
        {
            TransportCompression res{};
            if (config.has("grpc.transport_compression_type"))
            {
                res.setAlgorithm(config.getString("grpc.transport_compression_type"), ErrorCodes::INVALID_CONFIG_PARAMETER);
                res.setLevel(config.getInt("grpc.transport_compression_level", 0), ErrorCodes::INVALID_CONFIG_PARAMETER);
            }
            else
            {
                res.setAlgorithm(config.getString("grpc.compression", "none"), ErrorCodes::INVALID_CONFIG_PARAMETER);
                res.setLevel(config.getString("grpc.compression_level", "none"), ErrorCodes::INVALID_CONFIG_PARAMETER);
            }
            return res;
        }

    private:
        void setAlgorithm(const String & str, int error_code)
        {
            if (str == "none")
                algorithm = GRPC_COMPRESS_NONE;
            else if (str == "deflate")
                algorithm = GRPC_COMPRESS_DEFLATE;
            else if (str == "gzip")
                algorithm = GRPC_COMPRESS_GZIP;
            else if (str == "stream_gzip")
                throw Exception(ErrorCodes::INVALID_GRPC_QUERY_INFO, "STREAM_GZIP is no longer supported"); /// was flagged experimental in gRPC, removed as per v1.44
            else
                throw Exception(error_code, "Unknown compression algorithm: '{}'", str);
        }

        void setLevel(const String & str, int error_code)
        {
            if (str == "none")
                level = GRPC_COMPRESS_LEVEL_NONE;
            else if (str == "low")
                level = GRPC_COMPRESS_LEVEL_LOW;
            else if (str == "medium")
                level = GRPC_COMPRESS_LEVEL_MED;
            else if (str == "high")
                level = GRPC_COMPRESS_LEVEL_HIGH;
            else
                throw Exception(error_code, "Unknown compression level: '{}'", str);
        }

        void setLevel(int level_, int error_code)
        {
            if (0 <= level_ && level_ < GRPC_COMPRESS_LEVEL_COUNT)
                level = static_cast<grpc_compression_level>(level_);
            else
                throw Exception(error_code, "Compression level {} is out of range 0..{}", level_, GRPC_COMPRESS_LEVEL_COUNT - 1);
        }
    };

    /// A protobuf map has no order, so `profile` goes first for its constraints to bind the other settings.
    SettingsChanges settingsChangesFromMap(const google::protobuf::Map<std::string, std::string> & map)
    {
        SettingsChanges changes;
        for (const auto & [key, value] : map)
        {
            if (key == "profile")
                changes.insert(changes.begin(), {key, value});
            else
                changes.push_back({key, value});
        }
        return changes;
    }

    /// Gets session's timeout from query info or from the server config.
    std::chrono::steady_clock::duration getSessionTimeout(const GRPCQueryInfo & query_info, const Poco::Util::AbstractConfiguration & config)
    {
        auto session_timeout = query_info.session_timeout();
        if (session_timeout)
        {
            auto max_session_timeout = config.getUInt("max_session_timeout", 3600);
            if (session_timeout > max_session_timeout)
                throw Exception(ErrorCodes::INVALID_SESSION_TIMEOUT, "Session timeout '{}' is larger than max_session_timeout: {}. "
                    "Maximum session timeout could be modified in configuration file.",
                    std::to_string(session_timeout), std::to_string(max_session_timeout));
        }
        else
            session_timeout = config.getInt("default_session_timeout", 60);
        return std::chrono::seconds(session_timeout);
    }

    /// Generates a description of a query by a specified query info.
    /// This description is used for logging only.
    String getQueryDescription(const GRPCQueryInfo & query_info)
    {
        String str;
        /// Not the text: it can contain secrets, and `executeQuery` logs it with them hidden.
        if (!query_info.query().empty())
            str.append("query: ").append(std::to_string(query_info.query().size())).append(" bytes");
        if (!query_info.query_id().empty())
            str.append(str.empty() ? "" : ", ").append("query_id: ").append(query_info.query_id());
        if (!query_info.input_data().empty())
            str.append(str.empty() ? "" : ", ").append("input_data: ").append(std::to_string(query_info.input_data().size())).append(" bytes");
        if (query_info.external_tables_size())
            str.append(str.empty() ? "" : ", ").append("external tables: ").append(std::to_string(query_info.external_tables_size()));
        return str;
    }

    /// Generates a description of a result.
    /// This description is used for logging only.
    String getResultDescription(const GRPCResult & result)
    {
        String str;
        if (!result.output().empty())
            str.append("output: ").append(std::to_string(result.output().size())).append(" bytes");
        if (!result.totals().empty())
            str.append(str.empty() ? "" : ", ").append("totals");
        if (!result.extremes().empty())
            str.append(str.empty() ? "" : ", ").append("extremes");
        if (result.has_progress())
            str.append(str.empty() ? "" : ", ").append("progress");
        if (result.logs_size())
            str.append(str.empty() ? "" : ", ").append("logs: ").append(std::to_string(result.logs_size())).append(" entries");
        if (result.cancelled())
            str.append(str.empty() ? "" : ", ").append("cancelled");
        if (result.has_exception())
            str.append(str.empty() ? "" : ", ").append("exception");
        return str;
    }

    using CompletionCallback = std::function<void(bool)>;

    /// A boolean state protected by mutex able to wait until other thread sets it to a specific value.
    class BoolState
    {
    public:
        explicit BoolState(bool initial_value) : value(initial_value) {}

        bool get() const
        {
            std::lock_guard lock{mutex};
            return value;
        }

        void set(bool new_value)
        {
            std::lock_guard lock{mutex};
            if (value == new_value)
                return;
            value = new_value;
            changed.notify_all();
        }

        void wait(bool wanted_value) const
        {
            std::unique_lock lock{mutex};
            changed.wait(lock, [this, wanted_value]() { return value == wanted_value; });
        }

        bool waitFor(bool wanted_value, std::chrono::milliseconds timeout) const
        {
            std::unique_lock lock{mutex};
            return changed.wait_for(lock, timeout, [this, wanted_value]() { return value == wanted_value; });
        }

        /// Like `waitFor`, but a timeout of any length is waited in slices that `wait_for` can take.
        bool waitForMilliseconds(bool wanted_value, UInt64 timeout_ms) const
        {
            Stopwatch watch;
            for (UInt64 elapsed_ms = 0; elapsed_ms < timeout_ms; elapsed_ms = watch.elapsedMilliseconds())
                if (waitFor(wanted_value, saturatedMilliseconds(timeout_ms - elapsed_ms)))
                    return true;
            return false;
        }

    private:
        bool value;
        mutable std::mutex mutex;
        mutable std::condition_variable changed;
    };


    /// Requests a connection and provides low-level interface for reading and writing.
    class BaseResponder
    {
    public:
        virtual ~BaseResponder() = default;

        virtual void start(GRPCService & grpc_service,
                           grpc::ServerCompletionQueue & new_call_queue,
                           grpc::ServerCompletionQueue & notification_queue,
                           const CompletionCallback & callback) = 0;

        virtual void read(GRPCQueryInfo & query_info_, const CompletionCallback & callback) = 0;
        virtual void write(const GRPCResult & result, const CompletionCallback & callback) = 0;
        virtual void writeAndFinish(const GRPCResult & result, const grpc::Status & status, const CompletionCallback & callback) = 0;

        Poco::Net::SocketAddress getClientAddress() const
        {
            /// Returns a string like ipv4:127.0.0.1:55930 or ipv6:%5B::1%5D:55930
            String uri_encoded_peer = grpc_context.peer();

            constexpr const std::string_view ipv4_prefix = "ipv4:";
            constexpr const std::string_view ipv6_prefix = "ipv6:";

            bool ipv4 = uri_encoded_peer.starts_with(ipv4_prefix);
            bool ipv6 = uri_encoded_peer.starts_with(ipv6_prefix);

            if (!ipv4 && !ipv6)
            {
                /// gRPC clears the peer of a call it has cancelled, for example when the call's deadline expired.
                if (uri_encoded_peer.empty())
                    throw Exception(ErrorCodes::NETWORK_ERROR, "Cannot get the address of the client: the call was cancelled");
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected ipv4 or ipv6 protocol in peer address, got {}", uri_encoded_peer);
            }

            auto prefix = ipv4 ? ipv4_prefix : ipv6_prefix;
            auto family = ipv4 ? Poco::Net::AddressFamily::Family::IPv4 : Poco::Net::AddressFamily::Family::IPv6;

            uri_encoded_peer= uri_encoded_peer.substr(prefix.length());

            String peer;
            Poco::URI::decode(uri_encoded_peer, peer);

            return Poco::Net::SocketAddress{family, peer};
        }

        std::optional<String> getClientHeader(const String & key) const
        {
            const auto & client_metadata = grpc_context.client_metadata();
            auto it = client_metadata.find(key);
            if (it != client_metadata.end())
                return String{it->second.data(), it->second.size()};
            return std::nullopt;
        }

        const std::multimap<::grpc::string_ref, ::grpc::string_ref> & getClientHeaders() const
        {
            return grpc_context.client_metadata();
        }

        void setTransportCompression(const TransportCompression & transport_compression)
        {
            grpc_context.set_compression_algorithm(transport_compression.algorithm);
            grpc_context.set_compression_level(transport_compression.level);
        }

        /// Makes the pending operations of this call complete (with `ok` set to false).
        void cancel() { grpc_context.TryCancel(); }

        /// Whether gRPC has reported the call as done. Before the server sends the final status this
        /// can only mean the client cancelled the call or went away (or the deadline expired).
        bool isDone() const { return done.get(); }

        /// The tag passed to `AsyncNotifyWhenDone` is owned by the responder, and gRPC delivers it once
        /// the started call is finished or cancelled, so a started responder must not be destroyed
        /// before that. The caller must make sure the call ends: either by finishing it, or by `cancel`.
        void waitUntilDone() const { done.wait(true); }

    protected:
        /// Must be called by `start` before requesting the call. gRPC delivers the tag only for a call
        /// which has actually started, so a responder that never got a call is destroyed freely.
        void notifyWhenDone() { grpc_context.AsyncNotifyWhenDone(&on_done); }

        CompletionCallback * getCallbackPtr(const CompletionCallback & callback)
        {
            /// It would be better to pass callbacks to gRPC calls.
            /// However gRPC calls can be tagged with `void *` tags only.
            /// The map `callbacks` here is used to keep callbacks until they're called.
            std::lock_guard lock{mutex};
            size_t callback_id = next_callback_id;
            ++next_callback_id;
            auto & callback_in_map = callbacks[callback_id];
            callback_in_map = [this, callback, callback_id](bool ok)
            {
                CompletionCallback callback_to_call;
                {
                    std::lock_guard lock2{mutex};
                    callback_to_call = callback;
                    callbacks.erase(callback_id);
                }
                callback_to_call(ok);
            };
            return &callback_in_map;
        }

        grpc::ServerContext grpc_context;

    private:
        grpc::ServerAsyncReaderWriter<GRPCResult, GRPCQueryInfo> reader_writer{&grpc_context};
        std::unordered_map<size_t, CompletionCallback> callbacks;
        size_t next_callback_id = 0;
        std::mutex mutex;

        /// Set on queue_thread when gRPC delivers the `AsyncNotifyWhenDone` tag.
        BoolState done{false};
        CompletionCallback on_done = [this](bool) { done.set(true); };
    };

    enum CallType
    {
        CALL_SIMPLE,             /// ExecuteQuery() call
        CALL_WITH_STREAM_INPUT,  /// ExecuteQueryWithStreamInput() call
        CALL_WITH_STREAM_OUTPUT, /// ExecuteQueryWithStreamOutput() call
        CALL_WITH_STREAM_IO,     /// ExecuteQueryWithStreamIO() call
        CALL_MAX,
    };

    const char * getCallName(CallType call_type)
    {
        switch (call_type)
        {
            case CALL_SIMPLE: return "ExecuteQuery()";
            case CALL_WITH_STREAM_INPUT: return "ExecuteQueryWithStreamInput()";
            case CALL_WITH_STREAM_OUTPUT: return "ExecuteQueryWithStreamOutput()";
            case CALL_WITH_STREAM_IO: return "ExecuteQueryWithStreamIO()";
            case CALL_MAX: break;
        }
        UNREACHABLE();
    }

    bool isInputStreaming(CallType call_type)
    {
        return (call_type == CALL_WITH_STREAM_INPUT) || (call_type == CALL_WITH_STREAM_IO);
    }

    bool isOutputStreaming(CallType call_type)
    {
        return (call_type == CALL_WITH_STREAM_OUTPUT) || (call_type == CALL_WITH_STREAM_IO);
    }

    template <enum CallType call_type>
    class Responder;

    template<>
    class Responder<CALL_SIMPLE> : public BaseResponder
    {
    public:
        void start(GRPCService & grpc_service,
                  grpc::ServerCompletionQueue & new_call_queue,
                  grpc::ServerCompletionQueue & notification_queue,
                  const CompletionCallback & callback) override
        {
            notifyWhenDone();
            grpc_service.RequestExecuteQuery(&grpc_context, &query_info.emplace(), &response_writer, &new_call_queue, &notification_queue, getCallbackPtr(callback));
        }

        void read(GRPCQueryInfo & query_info_, const CompletionCallback & callback) override
        {
            if (!query_info.has_value())
            {
                callback(false);
                return;
            }

            query_info_ = std::move(query_info).value();
            query_info.reset();
            callback(true);
        }

        void write(const GRPCResult &, const CompletionCallback &) override
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Responder<CALL_SIMPLE>::write() should not be called");
        }

        void writeAndFinish(const GRPCResult & result, const grpc::Status & status, const CompletionCallback & callback) override
        {
            response_writer.Finish(result, status, getCallbackPtr(callback));
        }

    private:
        grpc::ServerAsyncResponseWriter<GRPCResult> response_writer{&grpc_context};
        std::optional<GRPCQueryInfo> query_info;
    };

    template<>
    class Responder<CALL_WITH_STREAM_INPUT> : public BaseResponder
    {
    public:
        void start(GRPCService & grpc_service,
                  grpc::ServerCompletionQueue & new_call_queue,
                  grpc::ServerCompletionQueue & notification_queue,
                  const CompletionCallback & callback) override
        {
            notifyWhenDone();
            grpc_service.RequestExecuteQueryWithStreamInput(&grpc_context, &reader, &new_call_queue, &notification_queue, getCallbackPtr(callback));
        }

        void read(GRPCQueryInfo & query_info_, const CompletionCallback & callback) override
        {
            reader.Read(&query_info_, getCallbackPtr(callback));
        }

        void write(const GRPCResult &, const CompletionCallback &) override
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Responder<CALL_WITH_STREAM_INPUT>::write() should not be called");
        }

        void writeAndFinish(const GRPCResult & result, const grpc::Status & status, const CompletionCallback & callback) override
        {
            reader.Finish(result, status, getCallbackPtr(callback));
        }

    private:
        grpc::ServerAsyncReader<GRPCResult, GRPCQueryInfo> reader{&grpc_context};
    };

    template<>
    class Responder<CALL_WITH_STREAM_OUTPUT> : public BaseResponder
    {
    public:
        void start(GRPCService & grpc_service,
                  grpc::ServerCompletionQueue & new_call_queue,
                  grpc::ServerCompletionQueue & notification_queue,
                  const CompletionCallback & callback) override
        {
            notifyWhenDone();
            grpc_service.RequestExecuteQueryWithStreamOutput(&grpc_context, &query_info.emplace(), &writer, &new_call_queue, &notification_queue, getCallbackPtr(callback));
        }

        void read(GRPCQueryInfo & query_info_, const CompletionCallback & callback) override
        {
            if (!query_info.has_value())
            {
                callback(false);
                return;
            }

            query_info_ = std::move(query_info).value();
            query_info.reset();
            callback(true);
        }

        void write(const GRPCResult & result, const CompletionCallback & callback) override
        {
            writer.Write(result, getCallbackPtr(callback));
        }

        void writeAndFinish(const GRPCResult & result, const grpc::Status & status, const CompletionCallback & callback) override
        {
            writer.WriteAndFinish(result, {}, status, getCallbackPtr(callback));
        }

    private:
        grpc::ServerAsyncWriter<GRPCResult> writer{&grpc_context};
        std::optional<GRPCQueryInfo> query_info;
    };

    template<>
    class Responder<CALL_WITH_STREAM_IO> : public BaseResponder
    {
    public:
        void start(GRPCService & grpc_service,
                  grpc::ServerCompletionQueue & new_call_queue,
                  grpc::ServerCompletionQueue & notification_queue,
                  const CompletionCallback & callback) override
        {
            notifyWhenDone();
            grpc_service.RequestExecuteQueryWithStreamIO(&grpc_context, &reader_writer, &new_call_queue, &notification_queue, getCallbackPtr(callback));
        }

        void read(GRPCQueryInfo & query_info_, const CompletionCallback & callback) override
        {
            reader_writer.Read(&query_info_, getCallbackPtr(callback));
        }

        void write(const GRPCResult & result, const CompletionCallback & callback) override
        {
            reader_writer.Write(result, getCallbackPtr(callback));
        }

        void writeAndFinish(const GRPCResult & result, const grpc::Status & status, const CompletionCallback & callback) override
        {
            reader_writer.WriteAndFinish(result, {}, status, getCallbackPtr(callback));
        }

    private:
        grpc::ServerAsyncReaderWriter<GRPCResult, GRPCQueryInfo> reader_writer{&grpc_context};
    };

    std::unique_ptr<BaseResponder> makeResponder(CallType call_type)
    {
        switch (call_type)
        {
            case CALL_SIMPLE: return std::make_unique<Responder<CALL_SIMPLE>>();
            case CALL_WITH_STREAM_INPUT: return std::make_unique<Responder<CALL_WITH_STREAM_INPUT>>();
            case CALL_WITH_STREAM_OUTPUT: return std::make_unique<Responder<CALL_WITH_STREAM_OUTPUT>>();
            case CALL_WITH_STREAM_IO: return std::make_unique<Responder<CALL_WITH_STREAM_IO>>();
            case CALL_MAX: break;
        }
        UNREACHABLE();
    }


    /// Implementation of ReadBuffer, which just calls a callback.
    class ReadBufferFromCallback : public ReadBuffer
    {
    public:
        explicit ReadBufferFromCallback(const std::function<std::pair<const void *, size_t>()> & callback_)
            : ReadBuffer(nullptr, 0), callback(callback_) {}

    private:
        bool nextImpl() override
        {
            const void * new_pos = nullptr;
            size_t new_size = 0;
            std::tie(new_pos, new_size) = callback();
            if (!new_size)
                return false;
            BufferBase::set(static_cast<BufferBase::Position>(const_cast<char *>(static_cast<const char *>(new_pos))), new_size, 0);
            return true;
        }

        std::function<std::pair<const void *, size_t>()> callback;
    };


    /// The responder of a call with the state shared with its fatal error callback.
    /// The callback captures it by `weak_ptr` and runs on another thread, possibly after the call is destroyed.
    class CallResponder
    {
    public:
        /// A call is created without a responder, so that a failure to create or register the call
        /// cannot destroy a started responder: the `AsyncNotifyWhenDone` tag is owned by the responder.
        void attach(std::unique_ptr<BaseResponder> && responder_)
        {
            std::lock_guard lock{mutex};
            chassert(!responder);
            responder = std::move(responder_);
        }

        /// Takes the responder back if the thread of the call could not be started.
        std::unique_ptr<BaseResponder> detach()
        {
            std::lock_guard lock{mutex};
            return std::move(responder);
        }

        Poco::Net::SocketAddress getClientAddress() const
        {
            std::lock_guard lock{mutex};
            return responder->getClientAddress();
        }

        std::optional<String> getClientHeader(const String & key) const
        {
            std::lock_guard lock{mutex};
            return responder->getClientHeader(key);
        }

        std::vector<std::pair<String, String>> getClientHeaders() const
        {
            std::lock_guard lock{mutex};
            std::vector<std::pair<String, String>> res;
            for (const auto & [key, value] : responder->getClientHeaders())
                res.emplace_back(String{key.data(), key.size()}, String{value.data(), value.size()});
            return res;
        }

        void setTransportCompression(const TransportCompression & transport_compression)
        {
            std::lock_guard lock{mutex};
            /// Initial metadata cannot change once the call is finished.
            if (!finished)
                responder->setTransportCompression(transport_compression);
        }

        void setLogsQueue(InternalTextLogsQueuePtr logs_queue_)
        {
            std::lock_guard lock{mutex};
            logs_queue = std::move(logs_queue_);
        }

        /// The logs taken from the queue are sent with the next result.
        void takeLogsFromQueue()
        {
            std::lock_guard lock{mutex};
            if (logs_queue)
                addLogsToResult(*logs_queue, unsent_logs);
        }

        bool hasUnsentLogs() const
        {
            std::lock_guard lock{mutex};
            return unsent_logs.logs_size() != 0;
        }

        void read(GRPCQueryInfo & query_info, const CompletionCallback & callback)
        {
            std::lock_guard lock{mutex};
            if (!responder || finished)
            {
                callback(false);
                return;
            }
            responder->read(query_info, callback);
        }

        /// Starts sending `result` with the unsent logs. Returns false if the call is finished.
        /// gRPC allows only one write at a time, so the previous write must be completed, see `waitWritten`.
        bool startWrite(GRPCResult & result, bool final)
        {
            std::lock_guard lock{mutex};
            if (!responder || finished)
                return false;
            startWriteLocked(result, final);
            return true;
        }

        void waitWritten() const { sending.wait(false); }

        /// Waits for the pending write at most `timeout_ms` milliseconds, then cancels the call: the write completes with `ok = false`.
        void waitWrittenOrCancel(UInt64 timeout_ms)
        {
            if (sending.waitForMilliseconds(false, timeout_ms))
                return;
            {
                std::lock_guard lock{mutex};
                if (responder)
                    responder->cancel();
            }
            sending.wait(false);
        }

        bool failedToSend() const { return failed_to_send; }

        bool isFinished() const
        {
            std::lock_guard lock{mutex};
            return !responder || finished;
        }

        bool fatalErrorReceived() const { return fatal_error; }

        /// Makes a pending read complete. If the call is finished, the read completes on its own.
        void cancel()
        {
            std::lock_guard lock{mutex};
            if (responder && !finished)
                responder->cancel();
        }

        /// Whether gRPC has reported the call as done. Before the server sends the final status this
        /// can only mean the client cancelled the call or went away (or the deadline expired).
        bool isDone() const
        {
            std::lock_guard lock{mutex};
            return !responder || responder->isDone();
        }

        /// No read may be in progress: its completion tag is owned by the responder. A pending write is canceled.
        void close()
        {
            std::lock_guard lock{mutex};
            if (!responder)
                return;

            /// If the call has not been finished, nothing would complete its pending operations
            /// (and deliver the `AsyncNotifyWhenDone` tag) on its own. A pending write completes with `ok = false`.
            if (!finished || sending.get())
                responder->cancel();
            sending.wait(false);

            /// The `AsyncNotifyWhenDone` tag is owned by the responder, so it has to outlive its delivery.
            responder->waitUntilDone();
            responder.reset();
        }

        /// Sends the final `FatalError` result with the remaining logs, and makes the call thread cancel the query.
        void sendFatalError()
        {
            std::unique_lock lock{mutex, fatal_error_lock_timeout};
            fatal_error = true;
            if (!lock.owns_lock() || !responder || finished)
                return;
            try
            {
                if (logs_queue)
                    addLogsToResult(*logs_queue, unsent_logs);
                GRPCResult result;
                result.mutable_exception()->set_name("FatalError");
                if (!waitWrittenOrCancelLocked())
                    return;
                startWriteLocked(result, /* final= */ true);
                /// A fatal signal terminates the process when this returns.
                waitWrittenOrCancelLocked();
            }
            catch (const std::exception &) // NOLINT(bugprone-empty-catch)
            {
            }
        }

    private:
        static void addLogsToResult(InternalTextLogsQueue & logs_queue, GRPCResult & result);

        /// `mutex` must be locked. If starting the write throws, nothing is changed.
        void startWriteLocked(GRPCResult & result, bool final)
        {
            result.mutable_logs()->Swap(unsent_logs.mutable_logs());
            sending.set(true);
            try
            {
                auto callback = [this](bool ok) { onWritten(ok); };
                if (final)
                    responder->writeAndFinish(result, {}, callback);
                else
                    responder->write(result, callback);
            }
            catch (...)
            {
                sending.set(false);
                result.mutable_logs()->Swap(unsent_logs.mutable_logs());
                throw;
            }
            if (final)
                finished = true;
        }

        void onWritten(bool ok)
        {
            /// Called on queue_thread.
            if (!ok)
                failed_to_send = true;
            sending.set(false);
        }

        /// `mutex` must be locked. Returns false if the client did not read the pending write in time and the call was canceled.
        bool waitWrittenOrCancelLocked()
        {
            if (sending.waitFor(false, fatal_error_write_timeout))
                return true;
            /// The pending write completes with `ok = false`.
            responder->cancel();
            sending.wait(false);
            return false;
        }

        /// The faulting thread can be the call thread, stopped in the signal handler while it holds `mutex`.
        static constexpr auto fatal_error_lock_timeout = std::chrono::seconds(1);

        /// For each write, well below the 300 s that the faulting thread waits for the fatal error to be handled.
        static constexpr auto fatal_error_write_timeout = std::chrono::seconds(10);

        /// Guards `responder`, `finished`, `logs_queue` and `unsent_logs`. Held only for short operations, never while waiting
        /// for the client, except by `sendFatalError`, for at most `fatal_error_write_timeout` per write.
        mutable std::timed_mutex mutex;
        std::unique_ptr<BaseResponder> responder;
        bool finished = false;
        InternalTextLogsQueuePtr logs_queue;
        GRPCResult unsent_logs;

        BoolState sending{false};
        std::atomic<bool> failed_to_send = false;
        std::atomic<bool> fatal_error = false;
    };


    /// Handles a connection after a responder is started (i.e. after getting a new call).
    class Call // NOLINT(clang-analyzer-optin.performance.Padding)
    {
    public:
        Call(CallType call_type_, IServer & iserver_, LoggerRawPtr log_);

        /// The responder is attached separately and can be taken back while the call is not started,
        /// so that a started responder is never destroyed by an exception, see `Runner::startCall`.
        void attachResponder(std::unique_ptr<BaseResponder> && responder_) { call_responder->attach(std::move(responder_)); }
        std::unique_ptr<BaseResponder> detachResponder() { return call_responder->detach(); }

        void run();

        void cancel() { call_responder->cancel(); }

        /// Whether gRPC has reported the call as done, see `CallResponder::isDone`.
        bool isDone() const { return call_responder->isDone(); }

    private:
        void receiveQuery();
        void executeQuery();

        void processInput();
        void initializePipeline(const Block & header);
        void createExternalTables();

        void generateOutput();

        void finishQuery();
        void onException(const Exception & exception);
        void releaseQueryIDAndSessionID();
        void close();

        void readQueryInfo();
        void startReadingQueryInfo();
        void readAheadQueryInfo();
        void waitForInitialQueryInfo();
        void throwIfFailedToReadQueryInfo();
        bool isQueryCancelled();

        void addQueryDetailsToResult();
        void addOutputFormatToResult();
        void addOutputColumnsNamesAndTypesToResult(const Block & headers);
        void addProgressToResult();
        void addTotalsToResult(const Block & totals);
        void addExtremesToResult(const Block & extremes);
        void addProfileInfoToResult(const ProfileInfo & info);
        void addOutputToResult(bool final);
        void sendResult();
        void throwIfFailedToSendResult();
        void sendException(const Exception & exception);

        const CallType call_type;
        const std::shared_ptr<CallResponder> call_responder;
        IServer & iserver;
        LoggerRawPtr log = nullptr;

        std::optional<Session> session;
        ContextMutablePtr query_context;
        std::optional<QueryScope> query_scope;
        OpenTelemetry::TracingContextHolderPtr thread_trace_context;
        String query_text;
        ASTPtr ast;
        ASTInsertQuery * insert_query = nullptr;
        String input_format;
        String input_data_delimiter;
        CompressionMethod input_compression_method = CompressionMethod::None;
        PODArray<char> output;
        String output_format;
        bool send_output_columns_names_and_types = false;
        CompressionMethod output_compression_method = CompressionMethod::None;
        int output_compression_level = 0;

        uint64_t interactive_delay = 100000;
        bool send_exception_with_stacktrace = true;
        bool input_function_is_used = false;

        BlockIO io;
        Progress progress;

        GRPCQueryInfo query_info; /// We reuse the same messages multiple times.
        GRPCResult result;

        bool initial_query_info_read = false;
        bool authenticated = false;
        bool finalize = false;
        bool cancelled = false;

        std::unique_ptr<ReadBuffer> read_buffer;
        std::unique_ptr<WriteBuffer> write_buffer;
        WriteBufferFromVector<PODArray<char>> * nested_write_buffer = nullptr;
        WriteBuffer * compressing_write_buffer = nullptr;
        std::unique_ptr<QueryPipeline> pipeline;
        std::unique_ptr<PullingPipelineExecutor> pipeline_executor;
        std::shared_ptr<IOutputFormat> output_format_processor;
        bool need_input_data_from_insert_query = true;
        bool need_input_data_from_query_info = true;
        bool need_input_data_delimiter = false;

        /// Extra query infos read ahead by `readAheadQueryInfo` and not consumed by `readQueryInfo` yet,
        /// in the order they were received. They precede `next_query_info_while_reading`.
        /// Each one is stored with its cost, see `readAheadCost`, and `read_ahead_bytes` is the total cost.
        std::deque<std::pair<GRPCQueryInfo, size_t>> read_ahead_query_infos;
        size_t read_ahead_bytes = 0;

        Stopwatch query_time;
        UInt64 waited_for_client_reading = 0;
        UInt64 waited_for_client_writing = 0;

        /// The following fields are accessed both from call_thread and queue_thread.
        BoolState reading_query_info{false};
        std::atomic<bool> failed_to_read_query_info = false;
        GRPCQueryInfo next_query_info_while_reading;
        std::atomic<bool> want_to_cancel = false;
        std::atomic<bool> check_query_info_contains_cancel_only = false;
    };

    Call::Call(CallType call_type_, IServer & iserver_, LoggerRawPtr log_)
        : call_type(call_type_), call_responder(std::make_shared<CallResponder>()), iserver(iserver_), log(log_)
    {
    }

    void Call::run()
    {
        try
        {
            DB::setThreadName(ThreadName::GRPC_SERVER_CALL);
            receiveQuery();
            executeQuery();
            processInput();
            generateOutput();
            finishQuery();
        }
        catch (Exception & exception)
        {
            onException(exception);
        }
        catch (Poco::Exception & exception)
        {
            onException(Exception{Exception::CreateFromPocoTag{}, exception});
        }
        catch (std::exception & exception)
        {
            onException(Exception{Exception::CreateFromSTDTag{}, exception});
        }
    }

    void Call::receiveQuery()
    {
        LOG_INFO(log, "Handling call {}", getCallName(call_type));

        readQueryInfo();

        if (query_info.cancel())
            throw Exception(ErrorCodes::INVALID_GRPC_QUERY_INFO, "Initial query info cannot set the 'cancel' field");

        LOG_DEBUG(log, "Received initial QueryInfo: {}", getQueryDescription(query_info));
    }

    void Call::executeQuery()
    {
        /// Retrieve user credentials.
        std::string user = query_info.user_name();
        std::string password = query_info.password();
        std::string quota_key = query_info.quota();
        Poco::Net::SocketAddress user_address = call_responder->getClientAddress();

        /// Authentication. The session is created before the empty-user-name check below, so that
        /// a prohibited anonymous attempt is recorded in `system.session_log` as a login failure.
        session.emplace(iserver.context(), ClientInfo::Interface::GRPC);

        if (user.empty())
        {
            /// An empty user name means the default session user (the `default_session_user` server setting).
            user = iserver.context()->getServerSettings()[ServerSetting::default_session_user];

            /// The default session user can be explicitly configured to be empty to prohibit
            /// connections without a user name, matching the native and Arrow Flight protocols.
            if (user.empty())
            {
                auto exception = Exception(ErrorCodes::AUTHENTICATION_FAILED,
                    "Anonymous connections are prohibited (the `default_session_user` server setting is empty), specify a user name.");
                session->onAuthenticationFailure(user, user_address, exception);
                throw exception; /// NOLINT
            }
        }

        session->authenticate(user, password, user_address);
        authenticated = true;
        session->setQuotaClientKey(quota_key);

        ClientInfo client_info = session->getClientInfo();

        /// Parse the OpenTelemetry traceparent header.
        auto traceparent = call_responder->getClientHeader("traceparent");
        if (traceparent)
        {
            String error;
            if (!client_info.client_trace_context.parseTraceparentHeader(traceparent.value(), error))
            {
                throw Exception(ErrorCodes::BAD_REQUEST_PARAMETER,
                    "Failed to parse OpenTelemetry traceparent header '{}': {}",
                    traceparent.value(), error);
            }
            auto tracestate = call_responder->getClientHeader("tracestate");
            client_info.client_trace_context.tracestate = tracestate.value_or("");
        }

        /// The user could specify session identifier and session timeout.
        /// It allows to modify settings, create temporary tables and reuse them in subsequent requests.
        if (!query_info.session_id().empty())
        {
            session->makeSessionContext(
                query_info.session_id(), getSessionTimeout(query_info, iserver.config()), query_info.session_check());
        }

        query_context = session->makeQueryContext(std::move(client_info));

        /// Extract query params from gRPC client context.
        for (const auto & [key, value] : call_responder->getClientHeaders())
        {
            if (key.starts_with("param_"))
                query_context->setQueryParameter(key.substr(6), value);
        }

        auto settings_changes = settingsChangesFromMap(query_info.settings());
        query_context->checkSettingsConstraints(settings_changes, SettingSource::QUERY);
        query_context->applySettingsChanges(settings_changes);

        query_context->setCurrentQueryId(query_info.query_id());
        query_scope = QueryScope::create(query_context, /* fatal_error_callback */
            [weak_call_responder = std::weak_ptr<CallResponder>(call_responder)]
            {
                if (auto shared_call_responder = weak_call_responder.lock())
                    shared_call_responder->sendFatalError();
            });

        /// Set up tracing context for this query on current thread
        thread_trace_context = std::make_unique<OpenTelemetry::TracingContextHolder>("GRPCServer",
            query_context->getClientInfo().client_trace_context,
            query_context->getSettingsRef(),
            query_context->getOpenTelemetrySpanLog());
        thread_trace_context->root_span.kind = OpenTelemetry::SpanKind::SERVER;

        /// Prepare for sending exceptions and logs.
        const Settings & settings = query_context->getSettingsRef();
        send_exception_with_stacktrace = settings[Setting::calculate_text_stack_trace];
        const auto client_logs_level = settings[Setting::send_logs_level];
        if (client_logs_level != LogsLevel::none)
        {
            auto logs_queue = std::make_shared<InternalTextLogsQueue>();
            logs_queue->max_priority = Poco::Logger::parseLevel(client_logs_level.toString());
            logs_queue->setSourceRegexp(settings[Setting::send_logs_source_regexp]);
            call_responder->setLogsQueue(logs_queue);
            CurrentThread::attachInternalTextLogsQueue(logs_queue, client_logs_level);
        }

        /// Set the current database if specified. Mirror it into the `database` setting too — with the
        /// same constraint check used by `USE` and the HTTP path — so it survives `executeQuery`'s
        /// re-application of the `database` setting after the query `SETTINGS` are resolved. Without this,
        /// an inherited profile / `QueryInfo.settings` `database` value would switch the query back to a
        /// different database before analysis, making unqualified names resolve in the wrong one.
        if (!query_info.database().empty())
        {
            SettingsChanges database_change;
            database_change.setSetting("database", query_info.database());
            query_context->checkSettingsConstraints(database_change, SettingSource::QUERY);
            query_context->applySettingsChanges(database_change);
            query_context->setCurrentDatabase(query_info.database());
        }

        /// Apply transport compression for this call.
        if (auto transport_compression = TransportCompression::fromQueryInfo(query_info))
            call_responder->setTransportCompression(*transport_compression);

        /// The interactive delay will be used to show progress.
        interactive_delay = settings[Setting::interactive_delay];
        query_context->setProgressCallback([this](const Progress & value) { return progress.incrementPiecewiseAtomically(value); });

        /// Parse the query.
        query_text = std::move(*(query_info.mutable_query()));
        const char * begin = query_text.data();
        const char * end = begin + query_text.size();
        ParserQuery parser(end, settings[Setting::allow_settings_after_format_in_insert]);
        ast = parseQuery(parser, begin, end, "", settings[Setting::max_query_size], settings[Setting::max_parser_depth], settings[Setting::max_parser_backtracks]);

        /// Apply the query text's own `SETTINGS` clause to `query_context` now — before resolving the
        /// formats below and before `executeQuery`. `settings` is a live reference to the context's
        /// settings, so the format resolution then sees the final values, and the `input()` table
        /// function (whose reader is initialized during planning, inside `executeQuery`, before any
        /// post-execution step) also reads the final `input_format` / `format` / `default_format`.
        /// `applySettingsFromQuery` is idempotent, so `executeQuery` re-applying the clause is harmless.
        InterpreterSetQuery::applySettingsFromQuery(ast, query_context);

        /// Choose input format. The explicit `input_format` / `format` settings (e.g. supplied via
        /// `QueryInfo.settings`) win over the `INSERT`'s `FORMAT` clause, matching the server query
        /// path (`InterpreterSetQuery::applySettingsFromQuery` -> `setInsertFormat`).
        insert_query = ast->as<ASTInsertQuery>();
        if (insert_query)
        {
            if (const String & input_format_setting = settings[Setting::input_format]; !input_format_setting.empty())
                input_format = input_format_setting;
            else if (const String & format_setting = settings[Setting::format]; !format_setting.empty())
                input_format = format_setting;
            else
            {
                input_format = insert_query->format;
                if (input_format.empty())
                    input_format = "Values";
            }
        }

        input_data_delimiter = query_info.input_data_delimiter();

        /// Choose output format. The explicit `output_format` / `format` settings (e.g. supplied via
        /// `QueryInfo.settings`) win over the query's `FORMAT` clause and the default format, matching
        /// the server query path (`resolveOutputFormatName`).
        query_context->setDefaultFormat(query_info.output_format());
        if (const String & output_format_setting = settings[Setting::output_format]; !output_format_setting.empty())
            output_format = output_format_setting;
        else if (const String & format_setting = settings[Setting::format]; !format_setting.empty())
            output_format = format_setting;
        else
        {
            if (const auto * ast_query_with_output = dynamic_cast<const ASTQueryWithOutput *>(ast.get());
                ast_query_with_output && ast_query_with_output->format_ast)
            {
                output_format = getIdentifierName(ast_query_with_output->format_ast);
            }
            if (output_format.empty())
                output_format = query_context->getDefaultFormat();
        }

        send_output_columns_names_and_types = query_info.send_output_columns();

        /// Choose compression.
        String input_compression_method_str = query_info.input_compression_type();
        if (input_compression_method_str.empty())
            input_compression_method_str = query_info.obsolete_compression_type();
        input_compression_method = chooseCompressionMethod("", input_compression_method_str);

        String output_compression_method_str = query_info.output_compression_type();
        if (output_compression_method_str.empty())
            output_compression_method_str = query_info.obsolete_compression_type();
        output_compression_method = chooseCompressionMethod("", output_compression_method_str);
        output_compression_level = query_info.output_compression_level();

        /// Set callback to create and fill external tables
        query_context->setExternalTablesInitializer([this] (ContextPtr context)
        {
            if (context != query_context)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected context in external tables initializer");
            createExternalTables();
        });

        /// Set callbacks to execute function input().
        query_context->setInputInitializer([this] (ContextPtr context, const ColumnsDescription &, const Block & header)
        {
            if (context != query_context)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected context in Input initializer");
            input_function_is_used = true;
            initializePipeline(header);
        });

        query_context->setInputBlocksReaderCallback([this](ContextPtr context) -> Block
        {
            if (context != query_context)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected context in InputBlocksReader");

            Block block;
            while (block.empty() && pipeline_executor->pull(block));

            return block;
        });

        /// For admission queue disconnect detection: the call is done before we send the final status
        /// only if the client cancelled it or disconnected.
        /// The callback is called on call_thread by `ProcessList::insert` while the query waits there.
        query_context->setConnectionAliveCheck([this]() -> bool
        {
            readAheadQueryInfo();
            return !want_to_cancel.load() && !call_responder->isDone();
        });

        /// Start executing the query.
        const auto * query_end = end;
        if (insert_query && insert_query->data)
        {
            query_end = insert_query->data;
        }
        String query(begin, query_end);
        io = ::DB::executeQuery(query, query_context).second;
    }

    void Call::processInput()
    {
        if (!io.pipeline.pushing())
            return;

        bool has_data_to_insert = (insert_query && insert_query->data)
                                  || !query_info.input_data().empty() || query_info.next_query_info();
        if (!has_data_to_insert)
        {
            if (!insert_query)
                throw Exception(ErrorCodes::NO_DATA_TO_INSERT, "Query requires data to insert, but it is not an INSERT query");

            const auto & settings = query_context->getSettingsRef();
            if (settings[Setting::throw_if_no_data_to_insert])
                throw Exception(ErrorCodes::NO_DATA_TO_INSERT, "No data to insert");

            return;
        }

        /// This is significant, because parallel parsing may be used.
        /// So we mustn't touch the input stream from other thread.
        initializePipeline(io.pipeline.getHeader());

        PushingPipelineExecutor executor(io.pipeline);
        executor.start();

        Block block;
        while (!isQueryCancelled() && pipeline_executor->pull(block))
        {
            if (!block.empty())
                executor.push(block);
        }

        if (isQueryCancelled())
            executor.cancel();
        else
            executor.finish();
    }

    void Call::initializePipeline(const Block & header)
    {
        chassert(!read_buffer);
        read_buffer = std::make_unique<ReadBufferFromCallback>([this]() -> std::pair<const void *, size_t>
        {
            if (need_input_data_from_insert_query)
            {
                need_input_data_from_insert_query = false;
                if (insert_query && insert_query->data && (insert_query->data != insert_query->end))
                {
                    need_input_data_delimiter = !input_data_delimiter.empty();
                    return {insert_query->data, insert_query->end - insert_query->data};
                }
            }

            while (true)
            {
                if (need_input_data_from_query_info)
                {
                    if (need_input_data_delimiter && !query_info.input_data().empty())
                    {
                        need_input_data_delimiter = false;
                        return {input_data_delimiter.data(), input_data_delimiter.size()};
                    }
                    need_input_data_from_query_info = false;
                    if (!query_info.input_data().empty())
                    {
                        need_input_data_delimiter = !input_data_delimiter.empty();
                        return {query_info.input_data().data(), query_info.input_data().size()};
                    }
                }

                if (!query_info.next_query_info())
                    break;

                if (!isInputStreaming(call_type))
                    throw Exception(ErrorCodes::INVALID_GRPC_QUERY_INFO, "next_query_info is allowed to be set only for streaming input");

                readQueryInfo();
                if (!query_info.query().empty() || !query_info.query_id().empty() || !query_info.settings().empty()
                    || !query_info.database().empty() || !query_info.input_data_delimiter().empty() || !query_info.output_format().empty()
                    || query_info.external_tables_size() || !query_info.user_name().empty() || !query_info.password().empty()
                    || !query_info.quota().empty() || !query_info.session_id().empty())
                {
                    throw Exception(ErrorCodes::INVALID_GRPC_QUERY_INFO,
                                    "Extra query infos can be used only to add more input data. "
                                    "Only the following fields can be set: input_data, next_query_info, cancel");
                }

                if (isQueryCancelled())
                    break;

                LOG_DEBUG(log, "Received extra QueryInfo: input_data: {} bytes", query_info.input_data().size());
                need_input_data_from_query_info = true;
            }

            return {nullptr, 0}; /// no more input data
        });

        read_buffer = wrapReadBufferWithCompressionMethod(
            std::move(read_buffer), input_compression_method,
            /*zstd_window_log_max=*/ 0, query_context->getSettingsRef()[Setting::snappy_mode]);

        chassert(!pipeline);

        const Settings & settings = query_context->getSettingsRef();

        auto source = query_context->getInputFormat(
            input_format,
            *read_buffer,
            header,
            settings[Setting::max_insert_block_size],
            std::nullopt,
            settings[Setting::max_insert_block_size_bytes],
            settings[Setting::min_insert_block_size_rows],
            settings[Setting::min_insert_block_size_bytes]);

        pipeline = std::make_unique<QueryPipeline>(std::move(source));
        pipeline_executor = std::make_unique<PullingPipelineExecutor>(*pipeline);
    }

    void Call::createExternalTables()
    {
        while (true)
        {
            for (const auto & external_table : query_info.external_tables())
            {
                String name = external_table.name();
                if (name.empty())
                    name = "_data";
                auto temporary_id = StorageID::createEmpty();
                temporary_id.table_name = name;

                /// If such a table does not exist, create it.
                StoragePtr storage;
                if (auto resolved = query_context->tryResolveStorageID(temporary_id, Context::ResolveExternal))
                {
                    storage = DatabaseCatalog::instance().getTable(resolved, query_context);
                }
                else
                {
                    NamesAndTypesList columns;
                    for (size_t column_idx : collections::range(external_table.columns_size()))
                    {
                        /// TODO: consider changing protocol
                        const auto & name_and_type = external_table.columns(static_cast<int>(column_idx));
                        NameAndTypePair column;
                        column.name = name_and_type.name();
                        if (column.name.empty())
                            column.name = "_" + std::to_string(column_idx + 1);
                        column.type = DataTypeFactory::instance().get(name_and_type.type());
                        columns.emplace_back(std::move(column));
                    }
                    auto temporary_table = TemporaryTableHolder(query_context, ColumnsDescription{columns}, {});
                    storage = temporary_table.getTable();
                    query_context->addExternalTable(temporary_id.table_name, std::move(temporary_table));
                }

                if (!external_table.data().empty())
                {
                    /// The data will be written directly to the table.
                    auto metadata_snapshot = storage->getInMemoryMetadataPtr(query_context, false);
                    auto sink = storage->write(ASTPtr(), metadata_snapshot, query_context, /*async_insert=*/false);

                    String format = external_table.format();
                    if (format.empty())
                        format = "TabSeparated";
                    ContextMutablePtr external_table_context = query_context;
                    ContextMutablePtr temp_context;
                    if (!external_table.settings().empty())
                    {
                        temp_context = Context::createCopy(query_context);
                        external_table_context = temp_context;
                        auto settings_changes = settingsChangesFromMap(external_table.settings());
                        external_table_context->checkSettingsConstraints(settings_changes, SettingSource::QUERY);
                        external_table_context->applySettingsChanges(settings_changes);
                    }
                    const Settings & settings = external_table_context->getSettingsRef();

                    /// Wrap the decompression buffer after the external table's own settings are applied, so a
                    /// per-table `snappy_mode` in `external_table.settings()` is honored (otherwise it would be
                    /// read from the outer `query_context` before the per-table settings take effect).
                    std::unique_ptr<ReadBuffer> buf = std::make_unique<ReadBufferFromMemory>(external_table.data().data(), external_table.data().size());
                    buf = wrapReadBufferWithCompressionMethod(
                        std::move(buf), chooseCompressionMethod("", external_table.compression_type()),
                        /*zstd_window_log_max=*/ 0, settings[Setting::snappy_mode]);

                    auto in = external_table_context->getInputFormat(
                        format,
                        *buf,
                        metadata_snapshot->getSampleBlock(),
                        settings[Setting::max_insert_block_size],
                        std::nullopt,
                        settings[Setting::max_insert_block_size_bytes],
                        settings[Setting::min_insert_block_size_rows],
                        settings[Setting::min_insert_block_size_bytes]);

                    QueryPipelineBuilder cur_pipeline;
                    cur_pipeline.init(Pipe(std::move(in)));
                    cur_pipeline.addTransform(std::move(sink));
                    cur_pipeline.setSinks([&](const SharedHeader & header, Pipe::StreamType)
                    {
                        return std::make_shared<EmptySink>(header);
                    });

                    auto external_table_pipeline = QueryPipelineBuilder::getPipeline(std::move(cur_pipeline));
                    external_table_pipeline.setNumThreads(1);
                    external_table_pipeline.setConcurrencyControl(false);
                    external_table_pipeline.disableReadProgress();
                    CompletedPipelineExecutor executor(external_table_pipeline);
                    executor.execute();
                }
            }

            if (!query_info.input_data().empty())
            {
                /// External tables must be created before executing query,
                /// so all external tables must be send no later sending any input data.
                break;
            }

            if (!query_info.next_query_info())
                break;

            if (!isInputStreaming(call_type))
                throw Exception(ErrorCodes::INVALID_GRPC_QUERY_INFO, "next_query_info is allowed to be set only for streaming input");

            readQueryInfo();
            if (!query_info.query().empty() || !query_info.query_id().empty() || !query_info.settings().empty()
                || !query_info.database().empty() || !query_info.input_data_delimiter().empty()
                || !query_info.output_format().empty() || !query_info.user_name().empty() || !query_info.password().empty()
                || !query_info.quota().empty() || !query_info.session_id().empty())
            {
                throw Exception(ErrorCodes::INVALID_GRPC_QUERY_INFO,
                                "Extra query infos can be used only "
                                "to add more data to input or more external tables. "
                                "Only the following fields can be set: "
                                "input_data, external_tables, next_query_info, cancel");
            }
            if (isQueryCancelled())
                break;
            LOG_DEBUG(log, "Received extra QueryInfo: external tables: {}", query_info.external_tables_size());
        }
    }

    void Call::generateOutput()
    {
        /// We add query_id and time_zone to the first result anyway.
        addQueryDetailsToResult();

        if (!io.pipeline.initialized() || io.pipeline.pushing())
            return;

        Block header;
        if (io.pipeline.pulling())
            header = io.pipeline.getHeader();

        if (output_compression_method != CompressionMethod::None)
            output.resize(DBMS_DEFAULT_BUFFER_SIZE); /// Must have enough space for compressed data.
        write_buffer = std::make_unique<WriteBufferFromVector<PODArray<char>>>(output);
        nested_write_buffer = static_cast<WriteBufferFromVector<PODArray<char>> *>(write_buffer.get());
        if (output_compression_method != CompressionMethod::None)
        {
            write_buffer = wrapWriteBufferWithCompressionMethod(
                std::move(write_buffer), output_compression_method, output_compression_level,
                /*zstd_window_log=*/ 0, query_context->getSettingsRef()[Setting::snappy_mode],
                DBMS_DEFAULT_BUFFER_SIZE, /* existing_memory */ nullptr, /* alignment */ 0, /* compress_empty */ true,
                query_context->getSettingsRef()[Setting::max_generic_compression_threads]);
            compressing_write_buffer = write_buffer.get();
        }

        output_format_processor = query_context->getOutputFormat(output_format, *write_buffer, header);
        Stopwatch after_send_progress;

        /// Unless the input() function is used we are not going to receive input data anymore.
        if (!input_function_is_used)
            check_query_info_contains_cancel_only = true;

        if (io.pipeline.pulling())
        {
            auto executor = std::make_shared<PullingAsyncPipelineExecutor>(io.pipeline);
            io.pipeline.setConcurrencyControl(query_context->getSettingsRef()[Setting::use_concurrency_control]);
            auto check_for_cancel = [&]
            {
                if (isQueryCancelled())
                {
                    /// Some work, e.g. `sleep`, checks only whether the query is cancelled in the process list.
                    query_context->killCurrentQuery();
                    try
                    {
                        executor->cancel();
                    }
                    catch (const Exception & e)
                    {
                        if (e.code() != ErrorCodes::QUERY_WAS_CANCELLED)
                            throw;
                    }
                    return false;
                }
                return true;
            };

            addOutputFormatToResult();
            addOutputColumnsNamesAndTypesToResult(header);

            Block block;
            while (check_for_cancel())
            {
                if (!executor->pull(block, interactive_delay / 1000))
                    break;

                throwIfFailedToSendResult();
                if (!check_for_cancel())
                    break;

                if (!block.empty() && !io.null_format)
                    output_format_processor->write(materializeBlock(block));

                if (after_send_progress.elapsedMicroseconds() >= interactive_delay)
                {
                    addProgressToResult();
                    after_send_progress.restart();
                }

                call_responder->takeLogsFromQueue();
                sendResult();

                throwIfFailedToSendResult();
                if (!check_for_cancel())
                    break;
            }

            if (!isQueryCancelled())
            {
                addTotalsToResult(executor->getTotalsBlock());
                addExtremesToResult(executor->getExtremesBlock());
                addProfileInfoToResult(executor->getProfileInfo());
            }
        }
        else
        {
            auto executor = std::make_shared<CompletedPipelineExecutor>(io.pipeline);
            auto callback = [&]() -> bool
            {
                throwIfFailedToSendResult();
                addProgressToResult();
                call_responder->takeLogsFromQueue();

                if (result.has_progress() || call_responder->hasUnsentLogs())
                    sendResult();

                throwIfFailedToSendResult();

                if (!isQueryCancelled())
                    return false;
                query_context->killCurrentQuery();
                return true;
            };
            executor->setCancelCallback(std::move(callback), interactive_delay / 1000);
            try
            {
                executor->execute();
            }
            catch (const Exception & e)
            {
                if (!cancelled || e.code() != ErrorCodes::QUERY_WAS_CANCELLED)
                    throw;
            }
        }

        output_format_processor->finalize();
    }

    void Call::finishQuery()
    {
        finalize = true;
        /// A cancelled call is finished as a success, and an executor that never started has not cancelled the pipeline.
        if (cancelled)
            io.pipeline.cancel();
        io.onFinish();
        addProgressToResult();
        query_scope->logPeakMemoryUsage();
        call_responder->takeLogsFromQueue();
        releaseQueryIDAndSessionID();
        sendResult();
        close();

        LOG_INFO(
            log,
            "Finished call {} in {:.3f} secs. (including reading by client: {:.3f}, writing by client: {:.3f})",
            getCallName(call_type),
            query_time.elapsedSeconds(),
            static_cast<double>(waited_for_client_reading) / 1000000000ULL,
            static_cast<double>(waited_for_client_writing) / 1000000000ULL);
    }

    void Call::onException(const Exception & exception)
    {
        /// Stops the format's writing thread before the output buffer is finalized.
        output_format_processor.reset();
        io.onException();

        LOG_ERROR(log, getExceptionMessageAndPattern(exception, send_exception_with_stacktrace));

        if (!call_responder->isFinished())
        {
            try
            {
                /// Try to send logs to client, but it could be risky too.
                call_responder->takeLogsFromQueue();
            }
            catch (...)
            {
                LOG_WARNING(log, "Couldn't send logs to client");
            }

            releaseQueryIDAndSessionID();

            try
            {
                sendException(exception);
            }
            catch (...)
            {
                LOG_WARNING(log, "Couldn't send exception information to the client");
            }
        }

        close();
    }

    void Call::releaseQueryIDAndSessionID()
    {
        /// releaseQueryIDAndSessionID() should be called before sending the final result to the client
        /// because the client may decide to send another query with the same query ID or session ID
        /// immediately after it receives our final result, and it's prohibited to have
        /// two queries executed at the same time with the same query ID or session ID.
        /// `io` goes as a whole: its callbacks read the process list elements of their contexts.
        io = {};
        if (query_context)
            query_context->setProcessListElement(nullptr);
        if (session)
            session->releaseSessionID();
    }

    void Call::close()
    {
        /// A speculative read started by `readQueryInfo` may still be in flight. Its completion
        /// handler writes into `next_query_info_while_reading` and is dispatched through a tag
        /// owned by the responder, so both have to outlive it.
        if (reading_query_info.get())
        {
            /// If the call has not been finished, nothing would complete that read on its own.
            call_responder->cancel();
            reading_query_info.wait(false);
        }

        call_responder->close();
        pipeline_executor.reset();
        pipeline = nullptr;
        output_format_processor.reset();
        read_buffer.reset();
        /// Not finalized when `sendFatalError` finished the call first.
        if (write_buffer)
            write_buffer->cancel();
        write_buffer.reset();
        nested_write_buffer = nullptr;
        compressing_write_buffer = nullptr;
        io = {};
        query_scope.reset();
        query_context.reset();
        thread_trace_context.reset();
        session.reset();
    }

    void Call::startReadingQueryInfo()
    {
        reading_query_info.set(true);
        /// If the read is not submitted (e.g. registering its callback throws), nothing would reset the flag,
        /// and `close` would wait for it forever.
        try
        {
            call_responder->read(next_query_info_while_reading, [this](bool ok)
            {
                /// Called on queue_thread.
                if (ok)
                {
                    const auto & nqi = next_query_info_while_reading;
                    if (check_query_info_contains_cancel_only)
                    {
                        if (!nqi.query().empty() || !nqi.query_id().empty() || !nqi.settings().empty() || !nqi.database().empty()
                            || !nqi.input_data().empty() || !nqi.input_data_delimiter().empty() || !nqi.output_format().empty()
                            || !nqi.user_name().empty() || !nqi.password().empty() || !nqi.quota().empty() || !nqi.session_id().empty())
                        {
                            LOG_WARNING(log, "Cannot add extra information to a query which is already executing. Only the 'cancel' field can be set");
                        }
                    }
                    if (nqi.cancel())
                        want_to_cancel = true;
                }
                else
                {
                    /// We cannot throw an exception right here because this code is executed
                    /// on queue_thread.
                    failed_to_read_query_info = true;
                }
                reading_query_info.set(false);
            });
        }
        catch (...)
        {
            reading_query_info.set(false);
            throw;
        }
    }

    /// The memory held by a query info buffered by `readAheadQueryInfo`. Not only `input_data` counts:
    /// extra query infos can also carry arbitrarily large `external_tables`, so charge the whole message.
    /// `ByteSizeLong` is not enough: the parser keeps the capacity of a string field which is overwritten
    /// by a later occurrence of the same field in the message, so a message with a small serialized size
    /// can hold a large allocation. `SpaceUsedLong` counts the retained storage, including the object itself,
    /// which bounds the number of buffered messages even if they are empty.
    size_t readAheadCost(const GRPCQueryInfo & query_info)
    {
        return query_info.SpaceUsedLong();
    }

    void Call::readQueryInfo()
    {
        if (!read_ahead_query_infos.empty())
        {
            /// The next query info has already been read by `readAheadQueryInfo`. A read of the following one
            /// is in flight or finished, so it must not be started here.
            auto & [read_ahead_query_info, cost] = read_ahead_query_infos.front();
            query_info = std::move(read_ahead_query_info);
            read_ahead_bytes -= cost;
            read_ahead_query_infos.pop_front();
            return;
        }

        auto finish_reading = [&]
        {
            if (reading_query_info.get())
            {
                Stopwatch client_writing_watch;
                if (!initial_query_info_read)
                    waitForInitialQueryInfo();
                else
                    reading_query_info.wait(false);
                waited_for_client_writing += client_writing_watch.elapsedNanoseconds();
            }
            throwIfFailedToReadQueryInfo();
            query_info = std::move(next_query_info_while_reading);
            initial_query_info_read = true;
        };

        if (!initial_query_info_read)
        {
            /// Initial query info hasn't been read yet, so we're going to read it now.
            startReadingQueryInfo();
        }

        /// Maybe it's reading a query info right now. Let it finish.
        finish_reading();

        if (isInputStreaming(call_type))
        {
            /// Next query info can contain more input data. Now we start reading a next query info,
            /// so another call of readQueryInfo() in the future will probably be able to take it.
            startReadingQueryInfo();
        }
    }

    void Call::readAheadQueryInfo()
    {
        /// While the query waits in `ProcessList::insert` (for an admission slot or for a replaced query),
        /// nothing consumes the extra query infos of a streaming input, so only a single speculative read
        /// is in flight. If that read brings input data, a later query info with the `cancel` field would
        /// stay unread until the query starts. To notice such cancellation, keep reading the stream ahead,
        /// but buffer a limited amount of data, because a queued query must not hold unbounded memory.
        /// The limit covers what is buffered here, on top of the single message the in-flight read holds
        /// anyway, as it does without reading ahead.
        static constexpr size_t max_read_ahead_bytes = 1024 * 1024;

        if (!isInputStreaming(call_type) || !initial_query_info_read || want_to_cancel || failed_to_read_query_info)
            return;
        if (reading_query_info.get())
            return;
        if (!next_query_info_while_reading.next_query_info())
            return; /// The client is not going to send more.

        /// Check the cost of the message that has been read before buffering it: a single large message
        /// must not be moved to the buffer, because the next read would then hold another one on top of it.
        /// Leave it in `next_query_info_while_reading` instead, and stop reading ahead until it is consumed.
        size_t cost = readAheadCost(next_query_info_while_reading);
        if (read_ahead_bytes + cost > max_read_ahead_bytes)
            return;

        read_ahead_bytes += cost;
        read_ahead_query_infos.emplace_back(std::move(next_query_info_while_reading), cost);
        next_query_info_while_reading.Clear();
        startReadingQueryInfo();
    }

    void Call::waitForInitialQueryInfo()
    {
        /// A client that has not authenticated must not hold the call's thread longer than a handshake.
        const UInt64 timeout_ms = iserver.context()->getServerSettings()[ServerSetting::handshake_timeout_milliseconds];
        if (timeout_ms == 0)
        {
            reading_query_info.wait(false);
            return;
        }

        if (reading_query_info.waitForMilliseconds(false, timeout_ms))
            return;

        call_responder->cancel();
        reading_query_info.wait(false);
        call_responder->close();
        throw Exception(ErrorCodes::TIMEOUT_EXCEEDED,
            "Handshake timeout exceeded ({} milliseconds): the initial QueryInfo was not received, see the `handshake_timeout_milliseconds` server setting",
            timeout_ms);
    }

    void Call::throwIfFailedToReadQueryInfo()
    {
        if (failed_to_read_query_info)
        {
            if (initial_query_info_read)
                throw Exception(ErrorCodes::NETWORK_ERROR, "Failed to read extra QueryInfo");
            throw Exception(ErrorCodes::NETWORK_ERROR, "Failed to read initial QueryInfo");
        }
    }

    bool Call::isQueryCancelled()
    {
        if (cancelled)
        {
            result.set_cancelled(true);
            return true;
        }

        if (want_to_cancel || call_responder->fatalErrorReceived())
        {
            LOG_INFO(log, "Query cancelled");
            cancelled = true;
            result.set_cancelled(true);
            return true;
        }

        return false;
    }

    void Call::addQueryDetailsToResult()
    {
        *result.mutable_query_id() = query_context->getClientInfo().current_query_id;
        *result.mutable_time_zone() = DateLUT::instance().getTimeZone();
    }

    void Call::addOutputFormatToResult()
    {
        *result.mutable_output_format() = output_format;
    }

    void Call::addOutputColumnsNamesAndTypesToResult(const Block & header)
    {
        if (!send_output_columns_names_and_types)
            return;
        for (const auto & column : header)
        {
            auto & name_and_type = *result.add_output_columns();
            *name_and_type.mutable_name() = column.name;
            *name_and_type.mutable_type() = column.type->getName();
        }
    }

    void Call::addProgressToResult()
    {
        auto values = progress.fetchValuesAndResetPiecewiseAtomically();
        if (!values.read_rows && !values.read_bytes && !values.total_rows_to_read && !values.written_rows && !values.written_bytes)
            return;
        auto & grpc_progress = *result.mutable_progress();
        /// Sum is used because we need to accumulate values for the case if streaming output is disabled.
        grpc_progress.set_read_rows(grpc_progress.read_rows() + values.read_rows);
        grpc_progress.set_read_bytes(grpc_progress.read_bytes() + values.read_bytes);
        grpc_progress.set_total_rows_to_read(grpc_progress.total_rows_to_read() + values.total_rows_to_read);
        grpc_progress.set_written_rows(grpc_progress.written_rows() + values.written_rows);
        grpc_progress.set_written_bytes(grpc_progress.written_bytes() + values.written_bytes);
    }

    void Call::addTotalsToResult(const Block & totals)
    {
        if (totals.empty())
            return;

        PODArray<char> memory;
        if (output_compression_method != CompressionMethod::None)
            memory.resize(DBMS_DEFAULT_BUFFER_SIZE); /// Must have enough space for compressed data.
        std::unique_ptr<WriteBuffer> buf = std::make_unique<WriteBufferFromVector<PODArray<char>>>(memory);
        buf = wrapWriteBufferWithCompressionMethod(
            std::move(buf), output_compression_method, output_compression_level,
            /*zstd_window_log=*/ 0, query_context->getSettingsRef()[Setting::snappy_mode],
            DBMS_DEFAULT_BUFFER_SIZE, /* existing_memory */ nullptr, /* alignment */ 0, /* compress_empty */ true,
            query_context->getSettingsRef()[Setting::max_generic_compression_threads]);
        auto format = query_context->getOutputFormat(output_format, *buf, totals);
        format->write(materializeBlock(totals));
        format->finalize();
        buf->finalize();

        result.mutable_totals()->assign(memory.data(), memory.size());
    }

    void Call::addExtremesToResult(const Block & extremes)
    {
        if (extremes.empty())
            return;

        PODArray<char> memory;
        if (output_compression_method != CompressionMethod::None)
            memory.resize(DBMS_DEFAULT_BUFFER_SIZE); /// Must have enough space for compressed data.
        std::unique_ptr<WriteBuffer> buf = std::make_unique<WriteBufferFromVector<PODArray<char>>>(memory);
        buf = wrapWriteBufferWithCompressionMethod(
            std::move(buf), output_compression_method, output_compression_level,
            /*zstd_window_log=*/ 0, query_context->getSettingsRef()[Setting::snappy_mode],
            DBMS_DEFAULT_BUFFER_SIZE, /* existing_memory */ nullptr, /* alignment */ 0, /* compress_empty */ true,
            query_context->getSettingsRef()[Setting::max_generic_compression_threads]);
        auto format = query_context->getOutputFormat(output_format, *buf, extremes);
        format->write(materializeBlock(extremes));
        format->finalize();
        buf->finalize();

        result.mutable_extremes()->assign(memory.data(), memory.size());
    }

    void Call::addProfileInfoToResult(const ProfileInfo & info)
    {
        auto & stats = *result.mutable_stats();
        stats.set_rows(info.rows);
        stats.set_blocks(info.blocks);
        stats.set_allocated_bytes(info.bytes);
        stats.set_applied_limit(info.hasAppliedLimit());
        stats.set_rows_before_limit(info.getRowsBeforeLimit());
        stats.set_applied_aggregation(info.hasAppliedAggregation());
        stats.set_rows_before_aggregation(info.getRowsBeforeAggregation());
    }

    void Call::addOutputToResult(bool final)
    {
        /// The output format can write to the buffer from another thread, and a failed write cancels the buffer,
        /// so the buffer is checked and copied under the format's writing lock.
        std::unique_lock<std::mutex> writing_lock;
        if (output_format_processor)
            writing_lock = output_format_processor->lockWriting();

        /// A canceled buffer holds incomplete output which can be neither finalized nor sent.
        if (!write_buffer || write_buffer->isCanceled())
            return;

        size_t output_size = 0;
        if (final)
        {
            if (compressing_write_buffer)
                LOG_DEBUG(log, "Compressing final {} bytes", compressing_write_buffer->offset());
            write_buffer->finalize();
            output_size = output.size();
        }
        else
        {
            if (compressing_write_buffer && compressing_write_buffer->offset())
            {
                LOG_DEBUG(log, "Compressing {} bytes", compressing_write_buffer->offset());
                compressing_write_buffer->sync();
            }
            output_size = nested_write_buffer->position() - output.data();
        }

        if (output_size)
        {
            result.mutable_output()->assign(output.data(), output_size);
            nested_write_buffer->restart(); /// We're going to reuse the same buffer again for next block of data.
        }
    }

    void CallResponder::addLogsToResult(InternalTextLogsQueue & logs_queue, GRPCResult & result)
    {
        static_assert(::clickhouse::grpc::LOG_NONE        == 0);
        static_assert(::clickhouse::grpc::LOG_FATAL       == static_cast<int>(Poco::Message::PRIO_FATAL));
        static_assert(::clickhouse::grpc::LOG_CRITICAL    == static_cast<int>(Poco::Message::PRIO_CRITICAL));
        static_assert(::clickhouse::grpc::LOG_ERROR       == static_cast<int>(Poco::Message::PRIO_ERROR));
        static_assert(::clickhouse::grpc::LOG_WARNING     == static_cast<int>(Poco::Message::PRIO_WARNING));
        static_assert(::clickhouse::grpc::LOG_NOTICE      == static_cast<int>(Poco::Message::PRIO_NOTICE));
        static_assert(::clickhouse::grpc::LOG_INFORMATION == static_cast<int>(Poco::Message::PRIO_INFORMATION));
        static_assert(::clickhouse::grpc::LOG_DEBUG       == static_cast<int>(Poco::Message::PRIO_DEBUG));
        static_assert(::clickhouse::grpc::LOG_TRACE       == static_cast<int>(Poco::Message::PRIO_TRACE));
        static_assert(::clickhouse::grpc::LOG_TEST        == static_cast<int>(Poco::Message::PRIO_TEST));

        MutableColumns columns;
        while (logs_queue.tryPop(columns))
        {
            if (columns.empty() || columns[0]->empty())
                continue;

            const auto & column_time = typeid_cast<const ColumnUInt32 &>(*columns[0]);
            const auto & column_time_microseconds = typeid_cast<const ColumnUInt32 &>(*columns[1]);
            const auto & column_query_id = typeid_cast<const ColumnString &>(*columns[3]);
            const auto & column_thread_id = typeid_cast<const ColumnUInt64 &>(*columns[4]);
            const auto & column_level = typeid_cast<const ColumnInt8 &>(*columns[5]);
            const auto & column_source = typeid_cast<const ColumnString &>(*columns[6]);
            const auto & column_text = typeid_cast<const ColumnString &>(*columns[7]);
            size_t num_rows = column_time.size();

            for (size_t row = 0; row != num_rows; ++row)
            {
                auto & log_entry = *result.add_logs();
                log_entry.set_time(column_time.getElement(row));
                log_entry.set_time_microseconds(column_time_microseconds.getElement(row));
                std::string_view query_id = column_query_id.getDataAt(row);
                log_entry.set_query_id(query_id.data(), query_id.size());
                log_entry.set_thread_id(column_thread_id.getElement(row));
                log_entry.set_level(static_cast<::clickhouse::grpc::LogsLevel>(column_level.getElement(row)));
                std::string_view source = column_source.getDataAt(row);
                log_entry.set_source(source.data(), source.size());
                std::string_view text = column_text.getDataAt(row);
                log_entry.set_text(text.data(), text.size());
            }
        }
    }

    void Call::sendResult()
    {
        /// gRPC doesn't allow to write anything to a finished responder.
        if (call_responder->isFinished())
            return;

        /// If output is not streaming then only the final result can be sent.
        bool send_final_message = finalize || result.has_exception() || result.cancelled();
        if (!send_final_message && !isOutputStreaming(call_type))
            return;

        addOutputToResult(send_final_message);

        if (!send_final_message && result.output().empty() && result.totals().empty() && result.extremes().empty() && !call_responder->hasUnsentLogs()
            && !result.has_progress() && !result.has_stats() && !result.has_exception() && !result.cancelled())
            return; /// Nothing to send.

        /// Wait for previous write to finish.
        /// (gRPC doesn't allow to start sending another result while the previous is still being sending.)
        Stopwatch client_reading_watch;
        call_responder->waitWritten();
        waited_for_client_reading += client_reading_watch.elapsedNanoseconds();
        throwIfFailedToSendResult();

        Stopwatch client_reading_final_watch;
        if (!call_responder->startWrite(result, send_final_message))
            return;

        LOG_DEBUG(log, "Sending {} result to the client: {}", (send_final_message ? "final" : "intermediate"), getResultDescription(result));

        /// gRPC has already retrieved all data from `result`, so we don't have to keep it.
        result.Clear();

        if (send_final_message)
        {
            /// Wait until the result is actually sent.
            /// A client that has not authenticated must not hold the call's thread by not taking its error.
            const UInt64 timeout_ms = authenticated ? 0 : iserver.context()->getServerSettings()[ServerSetting::handshake_timeout_milliseconds];
            if (timeout_ms)
                call_responder->waitWrittenOrCancel(timeout_ms);
            else
                call_responder->waitWritten();
            waited_for_client_reading += client_reading_final_watch.elapsedNanoseconds();
            throwIfFailedToSendResult();
            LOG_TRACE(log, "Final result has been sent to the client");
        }
    }

    void Call::throwIfFailedToSendResult()
    {
        if (call_responder->failedToSend())
            throw Exception(ErrorCodes::NETWORK_ERROR, "Failed to send result to the client");
    }

    void Call::sendException(const Exception & exception)
    {
        auto & grpc_exception = *result.mutable_exception();
        grpc_exception.set_code(exception.code());
        grpc_exception.set_name(exception.name());
        grpc_exception.set_display_text(exception.displayText());
        if (send_exception_with_stacktrace)
            grpc_exception.set_stack_trace(exception.getStackTraceString());
        sendResult();
    }
}


class GRPCServer::Runner
{
public:
    explicit Runner(GRPCServer & owner_)
        : owner(owner_)
        , log(owner.log)
        , max_waiting_calls(owner.iserver.context()->getServerSettings()[ServerSetting::listen_backlog])
    {
    }

    ~Runner()
    {
        try
        {
            stop();
        }
        catch (...)
        {
            tryLogCurrentException(log, "~Runner");
        }

        /// If `start` did not create the shutdown thread, shut down here: this is neither the completion-queue thread
        /// nor a thread holding `mutex`, so the completion-queue thread keeps delivering the tags meanwhile.
        if (shutdown_thread.joinable())
            shutdown_thread.join();
        else
            shutdownServer();

        if (queue_thread.joinable())
            queue_thread.join();
    }

    void start()
    {
        /// The thread for the blocking `grpc::Server::Shutdown` is created here rather than in `stop`, so that `stop`
        /// cannot fail to schedule it: `stop` runs during the server shutdown, where an exception would skip
        /// the cancellation of the queries and the shutdown deadline, and leave the server waiting forever.
        shutdown_thread = ThreadFromGlobalPool{[this]
        {
            {
                std::unique_lock lock{mutex};
                stop_requested.wait(lock, [this] { return should_stop; });
            }
            shutdownServer();
        }};

        startReceivingNewCalls();

        /// We run queue in a separate thread.
        auto runner_function = [this]
        {
            try
            {
                run();
            }
            catch (...)
            {
                tryLogCurrentException(log, "run");
            }
        };
        queue_thread = ThreadFromGlobalPool{runner_function};
    }

    void stop()
    {
        std::lock_guard lock{mutex};
        if (should_stop)
            return;

        should_stop = true;

        /// Drop the calls that wait for a thread: other servers can hold every thread until a later phase of the shutdown.
        for (auto & [call, pending] : waiting_calls)
        {
            std::lock_guard pending_lock{pending->mutex};
            if (!pending->call)
                continue; /// Its job has taken it.
            pending->call = nullptr;
            call->cancel();
            /// The started responder owns the `AsyncNotifyWhenDone` tag, so the call is kept until `run` sees it delivered.
            /// Moving the map node does not allocate.
            cancelled_calls.insert(current_calls.extract(call));
        }
        waiting_calls.clear();

        /// `grpc::Server::Shutdown` without a deadline blocks until every call which gRPC has already matched is
        /// released, including a call whose accept tag is still in the completion queue and has not reached
        /// `onNewCall` yet. Such a call is released only by the completion-queue thread, which needs `mutex` for it.
        /// So `grpc::Server::Shutdown` must run neither under `mutex` nor on the completion-queue thread: it runs on
        /// its own thread, while the completion-queue thread keeps finishing the current calls and cancelling
        /// the calls accepted after this point. It also must not block `stop`, because the server kills
        /// the unfinished queries only after `stop` returns. The thread was created in `start`, so `stop` only wakes it up
        /// and does not allocate anything.
        stop_requested.notify_all();
    }

    size_t getNumCurrentCalls() const
    {
        std::lock_guard lock{mutex};
        return current_calls.size();
    }

    size_t getNumCurrentThreads() const
    {
        std::lock_guard lock{mutex};
        return current_calls.size() - std::min(current_calls.size(), waiting_calls.size());
    }

    size_t getNumRefusedCalls() const { return num_refused_calls; }

private:
    /// A responder is kept in a list node from its creation, so that its ownership is transferred without allocations.
    using Responders = std::list<std::unique_ptr<BaseResponder>>;

    /// Shared by a waiting call's job and the runner, so that the job of a dropped call ends without using the runner.
    struct PendingCall
    {
        std::mutex mutex;
        Call * call = nullptr;
    };

    void startReceivingNewCalls()
    {
        std::lock_guard lock{mutex};
        responders_for_new_calls.resize(CALL_MAX);
        for (CallType call_type : collections::range(CALL_MAX))
            makeResponderForNewCall(call_type);
    }

    /// `mutex` is already locked. Either requests a new call, or throws and leaves no accept armed for `call_type`.
    void makeResponderForNewCall(CallType call_type)
    {
        /// The list node is allocated before the call is requested, so nothing can throw
        /// after gRPC got the tags which point into the responder.
        Responders new_responder;
        new_responder.push_back(makeResponder(call_type));

        new_responder.front()->start(
            owner.grpc_service, *owner.queue, *owner.queue,
            [this, call_type](bool ok) { onNewCall(call_type, ok); });

        responders_for_new_calls[call_type].splice(responders_for_new_calls[call_type].end(), new_responder);
    }

    /// `mutex` is already locked. Requests new calls for the call types which have no accept armed.
    /// A failure is not fatal: `run` retries it, and the completion queue keeps processing the other calls.
    void rearmAccepts() noexcept
    {
        if (should_stop)
        {
            /// No more accepts after `stop`: drop a pending retry, otherwise `run` would keep passing its expired
            /// deadline to `AsyncNext` and busy-poll until the completion queue shuts down.
            rearm_retry_time.reset();
            return;
        }

        for (CallType call_type : collections::range(CALL_MAX))
        {
            if (!responders_for_new_calls[call_type].empty())
                continue;

            try
            {
                fiu_do_on(FailPoints::grpc_server_fail_to_rearm_accept,
                {
                    throw Exception(ErrorCodes::FAULT_INJECTED, "Failed to rearm an accept (failpoint `grpc_server_fail_to_rearm_accept`)");
                });
                makeResponderForNewCall(call_type);
            }
            catch (...)
            {
                tryLogCurrentException(log, "Cannot accept new calls for now, will retry");
                rearm_retry_time = std::chrono::system_clock::now() + rearm_retry_interval;
                return;
            }
        }

        rearm_retry_time.reset();
    }

    void onNewCall(CallType call_type, bool responder_started_ok)
    {
        std::lock_guard lock{mutex};

        /// Moving the list node never allocates, so the started responder is always owned by something
        /// that survives an exception: gRPC will deliver the `AsyncNotifyWhenDone` tag owned by the responder.
        Responders responder;
        responder.splice(responder.end(), responders_for_new_calls[call_type]);

        if (should_stop)
        {
            /// A call which has started will deliver the `AsyncNotifyWhenDone` tag owned by the
            /// responder, so keep the responder until then.
            if (responder_started_ok)
                cancelAndRetain(responder);
            return;
        }

        rearmAccepts();

        /// Connection established and the responder has been started.
        /// So we pass this responder to a Call and make another responder for next connection.
        if (responder_started_ok)
            startCall(call_type, responder);
    }

    /// `mutex` is already locked. Cancels a started call which cannot be handled and keeps its responder
    /// until `run` sees its `AsyncNotifyWhenDone` tag delivered. Never allocates.
    void cancelAndRetain(Responders & responder) noexcept
    {
        responder.front()->cancel();
        cancelled_responders.splice(cancelled_responders.end(), responder);
    }

    /// `mutex` is already locked. Creates a `Call` for the started `responder` and schedules a thread for it.
    /// If any of that fails, the call is cancelled and its responder is retained, see `cancelAndRetain`.
    /// An exception here would stop the queue thread, and with it every other call.
    void startCall(CallType call_type, Responders & responder) noexcept
    {
        Call * new_call_ptr = nullptr;
        try
        {
            if (waiting_calls.size() >= max_waiting_calls)
            {
                ++num_refused_calls;
                LOG_WARNING(log, "Refusing call {}: {} calls wait for a thread, which is the `listen_backlog` limit",
                    getCallName(call_type), waiting_calls.size());
                cancelAndRetain(responder);
                return;
            }

            auto pending = std::make_shared<PendingCall>();
            /// The call has no responder yet, so it is destroyed freely if it cannot be registered.
            auto new_call = std::make_unique<Call>(call_type, owner.iserver, owner.log);
            new_call_ptr = current_calls.emplace(new_call.get(), std::move(new_call)).first->first;
            pending->call = new_call_ptr;
            waiting_calls.emplace(new_call_ptr, pending);

            new_call_ptr->attachResponder(std::move(responder.front()));

            fiu_do_on(FailPoints::grpc_server_fail_to_start_call,
            {
                throw Exception(ErrorCodes::FAULT_INJECTED, "Failed to start a call (failpoint `grpc_server_fail_to_start_call`)");
            });
            fiu_do_on(FailPoints::grpc_call_start_thread_fail,
            {
                throw Exception(ErrorCodes::CANNOT_SCHEDULE_TASK, "Cannot schedule a task: failpoint `grpc_call_start_thread_fail`");
            });

            auto job = [self = this, pending]
            {
                Call * call = nullptr;
                {
                    std::lock_guard pending_lock{pending->mutex};
                    call = std::exchange(pending->call, nullptr);
                }
                /// Dropped by `stop`: the runner can be destroyed already.
                if (call)
                    self->serveCall(call);
            };
            if (!owner.thread_pool.trySchedule(std::move(job)))
                throw Exception(ErrorCodes::CANNOT_SCHEDULE_TASK, "Cannot schedule a thread for the call");
        }
        catch (...)
        {
            tryLogCurrentException(log, "Cannot start a call, cancelling it");
            ++num_refused_calls;

            if (new_call_ptr)
            {
                /// No job holds the call: scheduling failed or was not reached. So nothing else uses the call and its responder.
                if (!responder.front())
                    responder.front() = new_call_ptr->detachResponder();
                waiting_calls.erase(new_call_ptr);
                current_calls.erase(new_call_ptr);
            }

            cancelAndRetain(responder);
        }
    }

    void serveCall(Call * call)
    {
        SCOPE_EXIT({ onFinishCall(call); });
        {
            std::lock_guard lock{mutex};
            waiting_calls.erase(call);
        }
        try
        {
            ThreadStatus thread_status;
            const auto & global_pool = GlobalThreadPool::instance();
            if (unlikely(global_pool.global_profiler_real_time_period_ns != 0 || global_pool.global_profiler_cpu_time_period_ns != 0))
                thread_status.initGlobalProfiler(
                    global_pool.global_profiler_real_time_period_ns, global_pool.global_profiler_cpu_time_period_ns);
            call->run();
        }
        catch (...)
        {
            tryLogCurrentException(log, "Cannot serve a call");
            call->cancel();
        }
    }

    void onFinishCall(Call * call)
    {
        /// Called on the call's thread, as its last access to the `call` and to the runner. Here we only move the `call`
        /// from `current_calls` to `finished_calls` (no allocation), and run() will actually destroy the `call`.
        std::lock_guard lock{mutex};
        waiting_calls.erase(call);
        /// A call which failed before closing its responder still waits for the `AsyncNotifyWhenDone` tag owned by it.
        if (call->isDone())
            finished_calls.insert(current_calls.extract(call));
        else
            cancelled_calls.insert(current_calls.extract(call));
        /// No tag has to follow the end of the last call, so `run` could miss it.
        shutdownQueueIfNoCalls();
    }

    void run()
    {
        DB::setThreadName(ThreadName::GRPC_SERVER_QUEUE);

        bool ok = false;
        void * tag = nullptr;

        while (true)
        {
            /// Only this thread sets `rearm_retry_time`, so a retry cannot be missed while waiting without a deadline.
            std::optional<std::chrono::system_clock::time_point> deadline;
            {
                std::lock_guard lock{mutex};
                deadline = rearm_retry_time;
            }

            auto status = grpc::CompletionQueue::GOT_EVENT;
            if (deadline)
                status = owner.queue->AsyncNext(&tag, &ok, *deadline);
            else if (!owner.queue->Next(&tag, &ok))
                status = grpc::CompletionQueue::SHUTDOWN;

            if (status == grpc::CompletionQueue::SHUTDOWN)
                break;

            if (status == grpc::CompletionQueue::GOT_EVENT)
            {
                /// A failure to handle one event must not stop the delivery of the tags of the other calls.
                try
                {
                    auto & callback = *static_cast<CompletionCallback *>(tag);
                    callback(ok);
                }
                catch (...)
                {
                    tryLogCurrentException(log, "Cannot handle an event of the completion queue");
                }
            }

            std::lock_guard lock{mutex};
            finished_calls.clear(); /// Destroy finished calls.
            std::erase_if(cancelled_responders, [](const auto & responder) { return responder->isDone(); });
            std::erase_if(cancelled_calls, [](const auto & call) { return call.second->isDone(); });

            if (rearm_retry_time && std::chrono::system_clock::now() >= *rearm_retry_time)
                rearmAccepts();

            /// If (should_stop == true) we continue processing while there are current calls.
            /// `grpc::Server::Shutdown` waits on another thread for all started calls to be released, so the cancelled
            /// responders must be destroyed for it to return, and that happens only when this thread delivers their tags.
            shutdownQueueIfNoCalls();
        }

        /// CompletionQueue::Next() returns false if the queue is fully drained and shut down.
    }

    /// Shuts down the gRPC server, which blocks until all the calls matched by gRPC are released, and then
    /// the completion queue. Must be called without `mutex` and not on the completion-queue thread.
    void shutdownServer() noexcept
    {
        try
        {
            /// Server should be shut down before CompletionQueue.
            if (owner.grpc_server)
                owner.grpc_server->Shutdown();

            std::lock_guard lock{mutex};
            should_stop = true;
            server_is_shut_down = true;
            shutdownQueueIfNoCalls();
        }
        catch (...)
        {
            tryLogCurrentException(log, "shutdownServer");
        }
    }

    /// Shuts down the completion queue if that isn't done yet, once the server is shut down and no call can start
    /// an operation on the queue anymore. It makes `CompletionQueue::Next` return false after the queue is drained.
    /// `mutex` is already locked.
    void shutdownQueueIfNoCalls()
    {
        if (!server_is_shut_down || queue_is_shut_down || !current_calls.empty() || !cancelled_responders.empty() || !cancelled_calls.empty())
            return;

        queue_is_shut_down = true;

        if (owner.queue)
            owner.queue->Shutdown();
    }

    GRPCServer & owner;
    LoggerRawPtr log;
    ThreadFromGlobalPool queue_thread;
    /// Runs the blocking `grpc::Server::Shutdown` once `should_stop` is set, see `start` and `stop`.
    ThreadFromGlobalPool shutdown_thread;
    /// Notified when `should_stop` is set by `stop`, wakes up `shutdown_thread`.
    std::condition_variable stop_requested;
    bool server_is_shut_down = false;
    bool queue_is_shut_down = false;
    static constexpr auto rearm_retry_interval = std::chrono::seconds(1);

    /// For each call type, the responder of the armed accept, or nothing if the accept could not be rearmed.
    std::vector<Responders> responders_for_new_calls;
    /// Set while some accept is not armed, see `rearmAccepts`.
    std::optional<std::chrono::system_clock::time_point> rearm_retry_time;
    const size_t max_waiting_calls;
    std::map<Call *, std::unique_ptr<Call>> current_calls;
    std::map<Call *, std::unique_ptr<Call>> finished_calls;
    UnorderedMapWithMemoryTracking<Call *, std::shared_ptr<PendingCall>> waiting_calls;
    std::atomic<size_t> num_refused_calls = 0;
    /// Responders of the started calls which were cancelled without a `Call`: accepted after `stop`, or failed
    /// to be dispatched. They wait for gRPC to deliver their `AsyncNotifyWhenDone` tag.
    Responders cancelled_responders;
    /// Calls which waited for a thread and were dropped by `stop`. They wait for gRPC to deliver
    /// the `AsyncNotifyWhenDone` tag owned by their responder.
    std::map<Call *, std::unique_ptr<Call>> cancelled_calls;
    bool should_stop = false;
    mutable std::mutex mutex;
};


GRPCServer::GRPCServer(IServer & iserver_, const Poco::Net::SocketAddress & address_to_listen_, TCPServerThreadPool & thread_pool_)
    : iserver(iserver_)
    , address_to_listen(address_to_listen_)
    , thread_pool(thread_pool_)
    , log(getRawLogger("GRPCServer"))
    , runner(std::make_unique<Runner>(*this))
{}

GRPCServer::~GRPCServer()
{
    runner.reset();
}

void GRPCServer::start()
{
    initGRPCLogging();
    grpc::ServerBuilder builder;
    builder.AddListeningPort(address_to_listen.toString(), makeCredentials(iserver.config()));
    builder.RegisterService(&grpc_service);
    builder.SetMaxSendMessageSize(iserver.config().getInt("grpc.max_send_message_size", -1));
    builder.SetMaxReceiveMessageSize(iserver.config().getInt("grpc.max_receive_message_size", -1));
    auto default_transport_compression = TransportCompression::fromConfiguration(iserver.config());
    builder.SetDefaultCompressionAlgorithm(default_transport_compression.algorithm);
    builder.SetDefaultCompressionLevel(default_transport_compression.level);

    queue = builder.AddCompletionQueue();
    grpc_server = builder.BuildAndStart();
    if (nullptr == grpc_server)
    {
        throw DB::Exception(DB::ErrorCodes::NETWORK_ERROR, "Can't start grpc server, there is a port conflict");
    }

    runner->start();
}


void GRPCServer::stop()
{
    /// Stop receiving new calls.
    runner->stop();
}

size_t GRPCServer::currentConnections() const
{
    return runner->getNumCurrentCalls();
}

size_t GRPCServer::currentThreads() const
{
    return runner->getNumCurrentThreads();
}

size_t GRPCServer::refusedConnections() const
{
    return runner->getNumRefusedCalls();
}

}
#endif
