#include <Access/Common/AccessFlags.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypesNumber.h>
#include <Formats/FormatSettings.h>
#include <Functions/FunctionBaseAI.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunction.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/LLMDeploymentRegistry.h>
#include <Interpreters/LLMQueryLog.h>
#include <base/scope_guard.h>
#include <Common/ErrorCodes.h>
#include <Common/Exception.h>
#include <Common/ProfileEvents.h>
#include <Common/Stopwatch.h>
#include <Common/UnorderedSetWithMemoryTracking.h>

#include <charconv>
#include <chrono>
#include <cmath>
#include <exception>

namespace ProfileEvents
{
extern const Event AIAPICalls;
extern const Event AIAPICallsFailed;
extern const Event AIInputTokens;
extern const Event AIOutputTokens;
extern const Event AICacheReadTokens;
extern const Event AICacheWriteTokens;
extern const Event AIRequestMicroseconds;
}

namespace DB
{

namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
extern const int SUPPORT_IS_DISABLED;
extern const int AI_PROVIDER_RESPONSE_INCOMPLETE;
extern const int LIMIT_EXCEEDED;
extern const int ACCESS_DENIED;
extern const int NAMED_COLLECTION_DOESNT_EXIST;
extern const int UNACCEPTABLE_URL;
extern const int NO_ZOOKEEPER;
extern const int KEEPER_EXCEPTION;
extern const int UNKNOWN_ELEMENT_IN_CONFIG;
extern const int INVALID_CONFIG_PARAMETER;
extern const int MALFORMED_AI_PROVIDER_RESPONSE;
extern const int AI_PROVIDER_RESPONSE_TRUNCATED;
extern const int RECEIVED_ERROR_FROM_REMOTE_IO_SERVER;
extern const int NETWORK_ERROR;
extern const int SOCKET_TIMEOUT;
extern const int CANNOT_READ_FROM_SOCKET;
extern const int CANNOT_WRITE_TO_SOCKET;
extern const int UNSUPPORTED_URI_SCHEME;
}

namespace
{

struct QueryOptions
{
    UInt64 max_tokens = 1024;
    double temperature = 0.7;
    String system_prompt;
};

template <typename T>
T parseParameter(const String & value, const String & name)
{
    T result{};
    auto [end, error] = std::from_chars(value.data(), value.data() + value.size(), result);
    if (error != std::errc{} || end != value.data() + value.size())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid `llmQuery` parameter '{}'", name);
    return result;
}

QueryOptions getOptions(const ColumnsWithTypeAndName & arguments)
{
    QueryOptions options;
    if (arguments.size() == 3)
    {
        const auto & map_column = assert_cast<const ColumnConst &>(*arguments[2].column);
        Field map_field = map_column.getDataColumn()[0];
        const auto & map = map_field.safeGet<Map>();
        UnorderedSetWithMemoryTracking<String> keys;
        for (const auto & item : map)
        {
            const auto & tuple = item.safeGet<Tuple>();
            const auto & key = tuple[0].safeGet<String>();
            const auto & value = tuple[1].safeGet<String>();
            if (!keys.insert(key).second)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Duplicate `llmQuery` parameter '{}'", key);
            if (key == "max_tokens")
                options.max_tokens = parseParameter<UInt64>(value, key);
            else if (key == "temperature")
                options.temperature = parseParameter<double>(value, key);
            else if (key == "system_prompt")
                options.system_prompt = value;
            else
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown `llmQuery` parameter '{}'", key);
        }
    }
    if (!options.max_tokens || options.max_tokens > 1000000)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "`llmQuery` max_tokens must be between 1 and 1000000");
    if (!std::isfinite(options.temperature) || options.temperature < 0 || options.temperature > 2)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "`llmQuery` temperature must be between 0 and 2");
    return options;
}

void setEventTime(LLMQueryLogElement & event)
{
    auto now = std::chrono::system_clock::now().time_since_epoch();
    event.event_time = std::chrono::duration_cast<std::chrono::seconds>(now).count();
    event.event_time_microseconds = Decimal64(std::chrono::duration_cast<std::chrono::microseconds>(now).count());
}

bool isRequestError(int code)
{
    return code == ErrorCodes::BAD_ARGUMENTS || code == ErrorCodes::ACCESS_DENIED || code == ErrorCodes::LIMIT_EXCEEDED
        || code == ErrorCodes::SUPPORT_IS_DISABLED || code == ErrorCodes::NAMED_COLLECTION_DOESNT_EXIST
        || code == ErrorCodes::UNACCEPTABLE_URL || code == ErrorCodes::NO_ZOOKEEPER || code == ErrorCodes::KEEPER_EXCEPTION
        || code == ErrorCodes::UNKNOWN_ELEMENT_IN_CONFIG || code == ErrorCodes::INVALID_CONFIG_PARAMETER
        || code == ErrorCodes::MALFORMED_AI_PROVIDER_RESPONSE || code == ErrorCodes::AI_PROVIDER_RESPONSE_TRUNCATED
        || code == ErrorCodes::AI_PROVIDER_RESPONSE_INCOMPLETE || code == ErrorCodes::RECEIVED_ERROR_FROM_REMOTE_IO_SERVER
        || code == ErrorCodes::NETWORK_ERROR || code == ErrorCodes::SOCKET_TIMEOUT || code == ErrorCodes::CANNOT_READ_FROM_SOCKET
        || code == ErrorCodes::CANNOT_WRITE_TO_SOCKET || code == ErrorCodes::UNSUPPORTED_URI_SCHEME;
}

String serializeRequest(const String & model, std::string_view prompt, const ColumnsWithTypeAndName & arguments)
{
    WriteBufferFromOwnString out;
    FormatSettings settings;
    writeCString("{\"model\":", out);
    writeJSONString(model, out, settings);
    writeCString(",\"prompt\":", out);
    writeJSONString(prompt, out, settings);
    writeCString(",\"params\":{", out);
    if (arguments.size() == 3)
    {
        Field field = (*arguments[2].column)[0];
        bool first = true;
        for (const auto & entry : field.safeGet<Map>())
        {
            const auto & tuple = entry.safeGet<Tuple>();
            if (!first)
                writeChar(',', out);
            first = false;
            writeJSONString(tuple[0].safeGet<String>(), out, settings);
            writeChar(':', out);
            writeJSONString(tuple[1].safeGet<String>(), out, settings);
        }
    }
    writeCString("}}", out);
    return std::move(out.str());
}

void appendResult(ColumnTuple & result, const LLMQueryLogElement & event)
{
    size_t i = 0;
    result.getColumn(i++).insert(event.query_id);
    result.getColumn(i++).insert(event.request_id);
    result.getColumn(i++).insert(event.start_time);
    result.getColumn(i++).insert(event.event_time_microseconds);
    result.getColumn(i++).insert(event.duration_microseconds);
    result.getColumn(i++).insert(event.route);
    result.getColumn(i++).insert(event.model);
    result.getColumn(i++).insert(event.deployment);
    result.getColumn(i++).insert(event.input_tokens);
    result.getColumn(i++).insert(event.output_tokens);
    result.getColumn(i++).insert(event.cache_read_tokens);
    result.getColumn(i++).insert(event.cache_write_tokens);
    result.getColumn(i++).insert(event.getStatus());
    result.getColumn(i++).insert(event.exception_code);
    result.getColumn(i++).insert(event.http_status);
    result.getColumn(i++).insert(event.error_message);
    result.getColumn(i++).insert(event.response);
}

void finishEvent(LLMQueryLogElement & event, const AIResponse & response, const Stopwatch & stopwatch)
{
    event.request.clear();
    event.response = response.result;
    event.finish_reason = response.raw_finish_reason;
    event.input_tokens = response.input_tokens;
    event.output_tokens = response.output_tokens;
    event.cache_read_tokens = response.cache_read_tokens;
    event.cache_write_tokens = response.cache_write_tokens;
    event.http_status = response.http_status;
    event.usage_known = response.usage_known;
    event.duration_microseconds = stopwatch.elapsedMicroseconds();
    setEventTime(event);
}

class FunctionLLMQuery final : public IFunction
{
public:
    static constexpr auto name = "llmQuery";

    explicit FunctionLLMQuery(ContextPtr context_)
        : context(std::move(context_))
    {
        FunctionBaseAI::throwIfNotAllowedInBackground(context);
    }

    static FunctionPtr create(ContextPtr context_)
    {
        return std::make_shared<FunctionLLMQuery>(std::move(context_));
    }
    String getName() const override
    {
        return name;
    }
    bool isVariadic() const override
    {
        return true;
    }
    size_t getNumberOfArguments() const override
    {
        return 0;
    }
    bool isStateful() const override
    {
        return true;
    }
    bool isDeterministic() const override
    {
        return false;
    }
    bool isDeterministicInScopeOfQuery() const override
    {
        return false;
    }
    bool isSuitableForConstantFolding() const override
    {
        return false;
    }
    bool isExpensive() const override
    {
        return true;
    }
    bool useDefaultImplementationForNulls() const override
    {
        return false;
    }
    bool useDefaultImplementationForConstants() const override
    {
        return false;
    }
    bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo &) const override
    {
        return true;
    }

    DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        FunctionArgumentDescriptors mandatory{
            {"model",
             [](const IDataType & type)
             {
                 return isString(type);
             },
             &isColumnConst,
             "const String"},
            {"prompt", &FunctionBaseAI::isStringOrNullableString, nullptr, "String or Nullable(String)"}};
        FunctionArgumentDescriptors optional{{"params", &FunctionBaseAI::isStringToStringMap, &isColumnConst, "const Map(String, String)"}};
        validateFunctionArguments(*this, arguments, mandatory, optional);
        auto string = std::make_shared<DataTypeString>();
        auto timestamp = std::make_shared<DataTypeDateTime64>(6, "UTC");
        auto uint64 = std::make_shared<DataTypeUInt64>();
        return FunctionBaseAI::wrapReturnTypeForNullablePrompt(
            arguments,
            1,
            std::make_shared<DataTypeTuple>(
                DataTypes{
                    string,
                    std::make_shared<DataTypeUUID>(),
                    timestamp,
                    timestamp,
                    uint64,
                    string,
                    string,
                    string,
                    uint64,
                    uint64,
                    uint64,
                    uint64,
                    string,
                    std::make_shared<DataTypeInt32>(),
                    std::make_shared<DataTypeUInt16>(),
                    string,
                    string},
                Names{
                    "query_id",
                    "request_id",
                    "start_time",
                    "end_time",
                    "duration_microseconds",
                    "model",
                    "upstream_model",
                    "deployment",
                    "input_tokens",
                    "output_tokens",
                    "cache_read_tokens",
                    "cache_write_tokens",
                    "status",
                    "error_code",
                    "http_status",
                    "error_message",
                    "response"}));
    }

    ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t rows) const override
    {
        auto result = removeNullable(result_type)->createColumn();
        auto & tuple_result = assert_cast<ColumnTuple &>(*result);
        auto null_map = result_type->isNullable() ? ColumnUInt8::create(rows, static_cast<UInt8>(0)) : nullptr;
        if (!rows)
        {
            if (null_map)
                return ColumnNullable::create(std::move(result), std::move(null_map));
            return result;
        }
        FunctionBaseAI::checkHasUser(context);
        const String model(arguments[0].column->getDataAt(0));
        auto request_log = context->getLLMQueryLog();
        QueryOptions options;
        ConnectionTimeouts timeouts;
        std::shared_ptr<LLMDeploymentRegistry> registry;
        LLMDeploymentSnapshot snapshot;
        std::exception_ptr configuration_error;
        try
        {
            FunctionBaseAI::throwIfNotAllowed(context);
            context->checkAccess(AccessType::llmQuery);
            options = getOptions(arguments);
            timeouts = FunctionBaseAI::getRequestTimeouts(context);
            registry = context->getLLMDeploymentRegistry();
            if (!request_log)
                throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "`llmQuery` requires the `llm_query_log` server configuration");
            snapshot = registry->getSnapshot(context);
            for (const auto & deployment : snapshot.deployments)
            {
                if (deployment.route == model && deployment.weight)
                    context->checkAccess(AccessType::NAMED_COLLECTION, deployment.credentials);
            }
        }
        catch (const Exception & error)
        {
            if (!isRequestError(error.code()))
                throw;
            configuration_error = std::current_exception();
        }
        catch (const Poco::OutOfMemoryException &)
        {
            throw;
        }
        catch (const Poco::Exception &)
        {
            configuration_error = std::current_exception();
        }
        auto prompt_column = arguments[1].column->convertToFullColumnIfConst();
        const auto * nullable = typeid_cast<const ColumnNullable *>(prompt_column.get());
        const auto & prompts = nullable ? nullable->getNestedColumn() : *prompt_column;
        auto quota = context->getAIQuotaTracker();

        for (size_t row = 0; row < rows; ++row)
        {
            if (nullable && nullable->getNullMapData()[row])
            {
                result->insertDefault();
                null_map->getData()[row] = 1;
                continue;
            }
            quota->throwIfCancelled();
            LLMQueryLogElement event;
            event.request_id = UUIDHelpers::generateV4();
            event.query_id = context->getCurrentQueryId();
            event.initial_query_id = context->getClientInfo().initial_query_id;
            event.user = context->getUserName();
            event.route = model;
            event.request = serializeRequest(model, prompts.getDataAt(row), arguments);
            setEventTime(event);
            event.start_time = event.event_time_microseconds;
            bool logged_start = false;
            auto log_start = [&]
            {
                if (request_log)
                    request_log->add(
                        [&](auto & entry)
                        {
                            entry = event;
                        });
                logged_start = true;
            };

            AIResponse response;
            Stopwatch stopwatch;
            std::unique_ptr<LLMDeploymentRegistry::Reservation> reservation;
            bool logged_terminal = false;
            SCOPE_EXIT({
                if (reservation)
                    reservation->recordUsage(response.input_tokens, response.output_tokens, response.usage_known);
                quota->recordTokens(response.input_tokens, response.output_tokens);
                ProfileEvents::increment(ProfileEvents::AIInputTokens, response.input_tokens);
                ProfileEvents::increment(ProfileEvents::AIOutputTokens, response.output_tokens);
                ProfileEvents::increment(ProfileEvents::AICacheReadTokens, response.cache_read_tokens);
                ProfileEvents::increment(ProfileEvents::AICacheWriteTokens, response.cache_write_tokens);
                ProfileEvents::increment(ProfileEvents::AIRequestMicroseconds, stopwatch.elapsedMicroseconds());
            });
            try
            {
                try
                {
                    if (configuration_error)
                        std::rethrow_exception(configuration_error);
                    reservation = registry->reserve(snapshot, model);
                    const auto & deployment = reservation->deployment;
                    event.deployment = deployment.name;
                    event.model = deployment.model;
                    event.config_version = snapshot.version;
                    auto credentials = FunctionBaseAI::resolveAINamedCollection(context, deployment.credentials);
                    auto provider = createAIProvider(
                        context, credentials.provider, credentials.endpoint, credentials.api_key, credentials.api_version);
                    AIChatRequest request;
                    request.function_name = name;
                    request.query_id = event.query_id;
                    request.initial_query_id = event.initial_query_id;
                    request.model = deployment.model;
                    request.user_message = FunctionBaseAI::sanitizeForModel(prompts.getDataAt(row));
                    request.system_prompt = FunctionBaseAI::sanitizeForModel(options.system_prompt);
                    request.max_tokens = options.max_tokens;
                    request.temperature = static_cast<float>(options.temperature);
                    log_start();
                    if (!quota->recordApiCall())
                        throw Exception(ErrorCodes::LIMIT_EXCEEDED, "`llmQuery` API-call quota is exhausted");
                    ProfileEvents::increment(ProfileEvents::AIAPICalls);
                    provider->call(
                        request,
                        timeouts,
                        response,
                        [&](const String & body)
                        {
                            event.provider_request = body;
                            reservation->markDispatched();
                        });
                    if (response.finish_reason != FinishReason::Complete && response.finish_reason != FinishReason::Unknown)
                        throw Exception(ErrorCodes::AI_PROVIDER_RESPONSE_INCOMPLETE, "The LLM provider did not return a complete response");
                    event.type = LLMQueryLogElement::RequestFinish;
                }
                catch (const Exception & error)
                {
                    if (!isRequestError(error.code()))
                        throw;
                    if (!logged_start)
                        log_start();
                    event.exception_code = error.code();
                    event.error_message = String(ErrorCodes::getName(error.code()));
                }
                catch (const Poco::OutOfMemoryException &)
                {
                    throw;
                }
                catch (const Poco::Exception & error)
                {
                    if (!logged_start)
                        log_start();
                    event.exception_code = getCurrentExceptionCode();
                    event.error_message = String("Provider or configuration failure: ") + error.name();
                }
                if (event.exception_code)
                {
                    event.type = LLMQueryLogElement::RequestException;
                    if (!event.provider_request.empty())
                        ProfileEvents::increment(ProfileEvents::AIAPICallsFailed);
                    if (response.http_status)
                        event.error_message += fmt::format(": HTTP {}", response.http_status);
                }
                finishEvent(event, response, stopwatch);
                if (request_log)
                    request_log->add(
                        [&](auto & entry)
                        {
                            entry = event;
                        });
                logged_terminal = true;
                quota->throwIfCancelled();
                appendResult(tuple_result, event);
            }
            catch (...)
            {
                if (logged_start && !logged_terminal && request_log)
                {
                    const auto code = getCurrentExceptionCode();
                    if (!event.exception_code && !event.provider_request.empty())
                        ProfileEvents::increment(ProfileEvents::AIAPICallsFailed);
                    try
                    {
                        /// `SystemLog::add` fills under a memory-tracker blocker, including after a memory-limit exception.
                        request_log->add(
                            [&](auto & entry)
                            {
                                entry = std::move(event);
                                finishEvent(entry, response, stopwatch);
                                entry.type = LLMQueryLogElement::RequestException;
                                entry.exception_code = code;
                                entry.error_message = String(ErrorCodes::getName(code));
                            });
                    }
                    catch (...)
                    {
                        /// Failure to append a best-effort log must not replace the query's original exception.
                        tryLogCurrentException(__PRETTY_FUNCTION__);
                    }
                }
                throw;
            }
        }
        if (null_map)
            return ColumnNullable::create(std::move(result), std::move(null_map));
        return result;
    }

private:
    ContextPtr context;
};

}

REGISTER_FUNCTION(LLMQuery)
{
    factory.registerFunction<FunctionLLMQuery>(FunctionDocumentation{
        .description = R"(
Sends a synchronous request using a configured public model name and returns a named tuple of request metadata, usage, status and response.
Deployments are managed through `system.llm_deployments`. Selection is weighted among deployments
with capacity on the current server. RPM, TPM and concurrency limits are per server, not cluster-wide.
TPM counts reported input plus output tokens at completion; in-flight calls may exceed the limit.
Unknown usage blocks new dispatch to that deployment for the remainder of its current TPM window.
Each dispatched request appends a start and terminal event to `system.llm_query_log`; events are
flushed asynchronously, like `system.query_log`. This function does not automatically retry requests.
Requires `allow_experimental_llm_query`, the `llmQuery` privilege and access to the named collections of enabled deployments for the public model.
)",
        .syntax = "llmQuery(model, prompt[, params])",
        .arguments
        = {{"model", "Constant public model name, resolved through the deployment registry.", {"String"}},
           {"prompt", "Question or prompt. A NULL prompt produces NULL without calling the provider.", {"String", "Nullable(String)"}},
           {"params",
            "Optional constant parameter map: `system_prompt`, `temperature` (0 to 2; default 0.7), and `max_tokens` (1 to 1000000; "
            "default 1024).",
            {"Map(String, String)"}}},
        .returned_value
        = {"Named tuple with `query_id`, `request_id`, `start_time`, `end_time`, `duration_microseconds`, `model`, `upstream_model`, "
           "`deployment`, `input_tokens`, `output_tokens`, `cache_read_tokens`, `cache_write_tokens`, `status`, `error_code`, "
           "`http_status`, `error_message`, and `response`. Request failures return error rows; SQL execution failures propagate as "
           "exceptions.",
           {"Tuple"}},
        .examples = {{"Ask a configured model", "SELECT (llmQuery('chat', 'What is 2 + 2?')).response", "4"}},
        .introduced_in = {26, 12},
        .category = FunctionDocumentation::Category::AI});
}

}
