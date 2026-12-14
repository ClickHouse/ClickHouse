#include <Common/timespanFromSeconds.h>
#include <Functions/FunctionBaseAI.h>
#include <Functions/AI/AICallResultCache.h>

#include <Access/Common/AccessType.h>
#include <Access/ContextAccess.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnNullable.h>
#include <Common/Exception.h>
#include <Common/HashTable/HashMap.h>
#include <Common/MemoryTrackerBlockerInThread.h>
#include <Common/MemoryTrackerUtils.h>
#include <Common/NamedCollections/NamedCollectionsFactory.h>
#include <Common/ProfileEvents.h>
#include <Common/RemoteHostFilter.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/SipHash.h>
#include <Common/StringUtils.h>
#include <Common/logger_useful.h>
#include <Common/memory.h>
#include <Common/scope_guard_safe.h>
#include <Core/ServerSettings.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <IO/ConnectionTimeouts.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <base/scope_guard.h>

#include <Poco/Net/IPAddress.h>
#include <Poco/URI.h>

#include <algorithm>
#include <chrono>
#include <future>
#include <limits>
#include <optional>
#include <utility>

namespace ProfileEvents
{
    extern const Event AIRowsProcessed;
    extern const Event AIRowsSkipped;
    extern const Event AICallResultCacheHits;
    extern const Event AICallResultCacheMisses;
}

namespace DB
{

namespace Setting
{
    extern const SettingsBool allow_ai_functions;
    extern const SettingsUInt64 ai_function_request_timeout_sec;
    extern const SettingsUInt64 ai_function_max_retries;
    extern const SettingsNonZeroUInt64 ai_function_max_concurrent_requests_per_thread;
    extern const SettingsUInt64 ai_function_retry_initial_delay_ms;
    extern const SettingsBool ai_function_throw_on_error;
    extern const SettingsString ai_function_text_default_credentials;
    extern const SettingsBool use_ai_call_result_cache;
}

namespace ServerSetting
{
    extern const ServerSettingsBool ai_function_allow_sql_named_collections;
}

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int BAD_ARGUMENTS;
    extern const int NOT_IMPLEMENTED;
    extern const int SUPPORT_IS_DISABLED;
}

namespace
{

/// Strip control characters (U+0000..U+001F except \t \n \r) that break JSON serialization.
String sanitizeForModel(std::string_view input)
{
    String output;
    output.reserve(input.size());
    for (unsigned char ch : input)
    {
        if (ch < 0x20 && ch != '\t' && ch != '\n' && ch != '\r')
            output.push_back(' ');
        else
            output.push_back(static_cast<char>(ch));
    }
    return output;
}

/// Whether an endpoint host refers to the local machine.
bool isLoopbackHost(const String & host)
{
    if (host == "localhost")
        return true;
    Poco::Net::IPAddress address;
    if (Poco::Net::IPAddress::tryParse(host, address))
        return address.isLoopback();
    return false;
}

/// Providers serialize integer fields (`max_tokens`, `dimensions`) as `Int64` (Poco JSON has no
/// UInt64). Reject values that would silently become negative after the cast.
void checkUIntFitsInt64(UInt64 value, std::string_view name)
{
    if (value > static_cast<UInt64>(std::numeric_limits<Int64>::max()))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "AI function parameter '{}' exceeds maximum ({})",
            name, std::numeric_limits<Int64>::max());
}

/// Parse a map value (string) into a `Field` of the parameter's kind.
Field parseAIParamValue(AIParamKind kind, const String & raw, std::string_view name)
{
    switch (kind)
    {
        case AIParamKind::String:
            return Field(raw);
        case AIParamKind::Float:
            try
            {
                return Field(parseFromString<Float64>(raw));
            }
            catch (...)
            {
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "AI function parameter '{}' must be a number, got '{}'", name, raw);
            }
        case AIParamKind::UInt:
        {
            /// Special UInt64 handling to avoid potential overflow
            UInt64 value = 0;
            ReadBufferFromString buf(raw);
            if (!tryReadIntText<ReadIntTextCheckOverflow::CHECK_OVERFLOW>(value, buf) || !buf.eof())
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "AI function parameter '{}' must be a non-negative integer, got '{}'", name, raw);
            checkUIntFitsInt64(value, name);
            return Field(value);
        }
    }
    std::unreachable();
}

/// Read a parameter's fallback value from the named collection (used when `inherit_from_collection`).
Field readAIParamFromCollection(AIParamKind kind, const NamedCollectionPtr & collection, std::string_view name)
{
    const String key(name);
    switch (kind)
    {
        case AIParamKind::String:
            return Field(collection->get<String>(key));
        case AIParamKind::Float:
            return Field(collection->get<Float64>(key));
        case AIParamKind::UInt:
        {
            UInt64 value = collection->get<UInt64>(key);
            checkUIntFitsInt64(value, name);
            return Field(value);
        }
    }
    std::unreachable();
}

}

bool FunctionBaseAI::isStringToStringMap(const IDataType & type)
{
    const auto * map_type = typeid_cast<const DataTypeMap *>(&type);
    return map_type && isString(map_type->getKeyType()) && isString(map_type->getValueType());
}

AIParamSpecs FunctionBaseAI::commonParams()
{
    return {
        /// `credentials` is required, but falls back to the default-credentials setting (handled in resolveAIParams).
        {"credentials", AIParamKind::String, std::nullopt},
        /// `model` is required, but is normally supplied by the named collection.
        {"model", AIParamKind::String, std::nullopt, /*inherit_from_collection=*/ true},
        {"max_tokens", AIParamKind::UInt, Field(DEFAULT_AI_MAX_TOKENS), /*inherit_from_collection=*/ true},
    };
}

AIParamSpecs FunctionBaseAI::allParams() const
{
    auto spec = commonParams();
    auto extra = functionParams();
    spec.insert(spec.end(), extra.begin(), extra.end());
    return spec;
}

namespace
{

constexpr auto cancellation_check_interval = std::chrono::milliseconds(100);

/// Waits for a submitted request. Throws once the query is killed or exceeds its time limit,
/// so a request queued behind other queries' requests does not hold the query.
template <typename Response>
std::optional<Response> waitForRequest(std::future<std::optional<Response>> & request, const AIQuotaTracker & quota)
{
    while (request.wait_for(cancellation_check_interval) != std::future_status::ready)
        quota.throwIfCancelled();
    return request.get();
}

/// Waits for the submitted requests to finish, until the query is killed or exceeds its time limit.
/// The tasks own everything they use, so they may outlive the query.
template <typename Response>
void drainRequests(VectorWithMemoryTracking<std::future<std::optional<Response>>> & requests, const AIQuotaTracker & quota)
{
    for (auto & request : requests)
    {
        if (!request.valid())
            continue;
        while (request.wait_for(cancellation_check_interval) != std::future_status::ready)
            if (quota.isCancelled())
                return;
    }
}

const Field & getResolvedAIParam(const AIParamValues & values, std::string_view key)
{
    auto it = values.find(key);
    chassert(it != values.end());
    return it->second;
}

}

String FunctionBaseAI::AIParams::getString(std::string_view key) const
{
    return getResolvedAIParam(values, key).safeGet<String>();
}

Float64 FunctionBaseAI::AIParams::getFloat(std::string_view key) const
{
    return getResolvedAIParam(values, key).safeGet<Float64>();
}

UInt64 FunctionBaseAI::AIParams::getUInt(std::string_view key) const
{
    return getResolvedAIParam(values, key).safeGet<UInt64>();
}

FunctionBaseAI::AIParams FunctionBaseAI::resolveAIParams(
    const ContextPtr & context,
    const ColumnsWithTypeAndName & arguments,
    const AIParamSpecs & spec,
    const String & default_credentials)
{
    /// The parameter map, when present, is the last argument (validated as a const Map(String, String)
    /// by getReturnTypeImpl). Read it into a plain string->string map.
    std::map<String, String, std::less<>> map_values; // STYLE_CHECK_ALLOW_STD_CONTAINERS
    if (!arguments.empty() && isStringToStringMap(*arguments.back().type))
    {
        const auto * map_const = typeid_cast<const ColumnConst *>(arguments.back().column.get());
        if (!map_const)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "AI function parameter map must be a constant");

        const Map & map = (*map_const->getDataColumnPtr())[0].safeGet<Map>();
        for (const auto & element : map)
        {
            const Tuple & kv = element.safeGet<Tuple>();
            const String & key = kv[0].safeGet<String>();
            if (!map_values.emplace(key, kv[1].safeGet<String>()).second)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Duplicate AI function parameter '{}' in the parameter map", key);
        }
    }

    /// Reject unknown keys so typos surface immediately instead of being silently ignored.
    for (const auto & [key, _] : map_values)
    {
        bool known = std::any_of(spec.begin(), spec.end(), [&](const AIParamSpec & p) { return p.name == key; });
        if (!known)
        {
            if (key == "model")
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "This function does not accept 'model' in the parameter map; pass 'model' to the function directly");
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown AI function parameter '{}'", key);
        }
    }

    /// Resolve credentials first: they name the collection everything else is read from.
    String credentials;
    if (auto it = map_values.find("credentials"); it != map_values.end())
        credentials = it->second;
    else
        credentials = default_credentials;

    if (credentials.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "AI function requires credentials: pass 'credentials' in the parameter map or set the default-credentials setting");

    const auto & collection = NamedCollectionFactory::instance().get(credentials, context);
    if (!context->getServerSettings()[ServerSetting::ai_function_allow_sql_named_collections]
        && collection->getSourceId() != NamedCollection::SourceId::CONFIG)
        throw Exception(ErrorCodes::ACCESS_DENIED,
            "AI named collection '{}' is not defined in the server configuration file, and the server setting "
            "'ai_function_allow_sql_named_collections' is disabled", credentials);

    AIParams params;
    params.collection.collection_name = credentials;
    params.collection.provider = collection->getOrDefault<String>("provider", "");
    params.collection.endpoint = collection->getOrDefault<String>("endpoint", "");
    params.collection.api_key = collection->getOrDefault<SecretString>("api_key");
    params.collection.api_version = collection->getOrDefault<String>("api_version", "");

    if (params.collection.provider.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "AI named collection '{}' must have 'provider'", credentials);
    if (params.collection.endpoint.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "AI named collection '{}' must have 'endpoint'", credentials);

    /// The endpoint can carry a secret, so the error below names only the collection.
    Poco::URI endpoint_uri;
    try
    {
        endpoint_uri = Poco::URI(params.collection.endpoint);
    }
    catch (const Poco::SyntaxException &)
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "AI named collection '{}' has a malformed endpoint", credentials);
    }

    if (endpoint_uri.getScheme() != "http" && endpoint_uri.getScheme() != "https")
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "AI named collection '{}' has an endpoint with an unsupported scheme, expected 'http' or 'https'", credentials);

    context->getRemoteHostFilter().checkURL(endpoint_uri);

    /// Refuse to send prompts and API keys over an unencrypted connection to a remote host.
    /// Local hosts are exempt, the `allow_insecure_endpoint` key of the collection overrides the check.
    if (endpoint_uri.getScheme() != "https"
        && !isLoopbackHost(endpoint_uri.getHost())
        && !collection->getOrDefault<bool>("allow_insecure_endpoint", false))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "AI named collection '{}' uses an insecure endpoint: prompts and the API key would be sent to a "
            "remote host over an unencrypted connection. Use an 'https://' endpoint, or set "
            "'allow_insecure_endpoint = 1' in the named collection to allow plaintext requests to remote hosts.",
            credentials);

    /// A function that does not declare `model` (i.e. `aiEmbed`, which takes it as an argument) must
    /// not silently ignore a `model` defined in the named collection: reject it instead.
    const bool declares_model = std::any_of(spec.begin(), spec.end(), [](const AIParamSpec & p) { return p.name == "model"; });
    if (!declares_model && collection->has("model"))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "AI named collection '{}' defines 'model', which this function does not read from the named collection; "
            "remove it from the collection and pass 'model' to the function directly", credentials);

    /// Resolve every declared parameter: map override -> named collection (if inherited) -> default.
    for (const auto & p : spec)
    {
        if (p.name == "credentials")
            continue;

        if (auto it = map_values.find(p.name); it != map_values.end())
            params.values.emplace(String(p.name), parseAIParamValue(p.kind, it->second, p.name));
        else if (p.inherit_from_collection && collection->has(String(p.name)))
            params.values.emplace(String(p.name), readAIParamFromCollection(p.kind, collection, p.name));
        else if (p.default_value)
            params.values.emplace(String(p.name), *p.default_value);
        else
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "AI named collection '{}' must have '{}', or it must be passed in the parameter map", credentials, p.name);
    }

    return params;
}

AIRequestPolicy FunctionBaseAI::makeRequestPolicy(const ContextPtr & context)
{
    const auto & settings = context->getSettingsRef();

    AIRequestPolicy policy;
    policy.timeouts = ConnectionTimeouts::getHTTPTimeouts(settings, context->getServerSettings());
    policy.timeouts.receive_timeout = timespanFromSeconds(settings[Setting::ai_function_request_timeout_sec].value);
    policy.max_retries = settings[Setting::ai_function_max_retries].value;
    policy.retry_initial_delay_ms = settings[Setting::ai_function_retry_initial_delay_ms].value;
    policy.throw_on_error = settings[Setting::ai_function_throw_on_error].value;

    constexpr UInt64 max_retries_limit = 5;
    constexpr UInt64 retry_initial_delay_ms_limit = 10'000;
    if (policy.max_retries > max_retries_limit)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Setting 'ai_function_max_retries' is {}, the maximum is {}", policy.max_retries, max_retries_limit);
    if (policy.retry_initial_delay_ms > retry_initial_delay_ms_limit)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Setting 'ai_function_retry_initial_delay_ms' is {}, the maximum is {}", policy.retry_initial_delay_ms, retry_initial_delay_ms_limit);

    return policy;
}

void FunctionBaseAI::insertProcessedResult(IColumn & column, const String & processed) const
{
    column.insertData(processed.data(), processed.size());
}

void FunctionBaseAI::checkHasUser(const ContextPtr & context)
{
    if (context->getUserID() && !context->isBackgroundContext())
        return;

    /// A background operation is retried, and its failure is visible only in the logs and system tables.
    context->addOrUpdateWarningMessage(
        Context::WarningType::AI_FUNCTION_IN_BACKGROUND_OPERATION,
        PreformattedMessage::create(
            "A background operation (merge, mutation or `Buffer` flush) failed because it evaluates an AI function, "
            "which is executed only in queries run by a user. {}Remove the AI function from the table's keys, TTL, "
            "skip indexes, projections, `DEFAULT` and `MATERIALIZED` columns and constraints.",
            context->getCurrentQueryId().empty() ? "" : fmt::format("Last failed task: {}. ", context->getCurrentQueryId())));

    throw Exception(ErrorCodes::ACCESS_DENIED,
        "AI functions cannot be executed without a user, e.g. in background merges, mutations or `Buffer` flushes");
}

void FunctionBaseAI::throwIfNotAllowed(const ContextPtr & context)
{
    if (!context->getSettingsRef()[Setting::allow_ai_functions])
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "AI functions are disabled. Set `allow_ai_functions` to enable them");

    if (context->isAnalyzingBackgroundExpressions())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "AI functions cannot be used in expressions executed in the background: mutations, keys, TTL, skip indexes "
            "and projections. Use a lightweight `UPDATE` or `INSERT ... SELECT` instead");
}

AIParamSpecs FunctionBaseAI::embeddingParams()
{
    return {
        {"credentials", AIParamKind::String, std::nullopt},
        {"dimensions", AIParamKind::UInt, Field(UInt64(0))},
    };
}

AICallResultCachePtr FunctionBaseAI::getResultCache(const ContextPtr & context)
{
    if (!context->getSettingsRef()[Setting::use_ai_call_result_cache])
        return nullptr;
    auto cache = context->getAICallResultCache();
    if (!cache || cache->maxSizeInBytes() == 0)
        return nullptr;
    return cache;
}

namespace
{

void hashString(SipHash & hash, std::string_view str)
{
    hash.update(str.size());
    hash.update(str);
}

}

void FunctionBaseAI::AINamedCollectionConfig::updateHash(SipHash & hash) const
{
    hashString(hash, provider);
    hashString(hash, endpoint);
    hashString(hash, api_version);
    /// Keys at the same endpoint can reach different accounts, deployments or policies, and a key that the provider
    /// would reject must not get a response cached for another key. Only the hash keeps the key, not the key itself.
    hashString(hash, api_key);
}

namespace
{

/// Hash of the parts of a request that are the same for every input of one AI function call. The user is part of
/// it, so that a user never receives a response cached for a request of another user, and cannot tell from the
/// cache counters or from the latency which requests other users sent.
SipHash hashRequestPrefix(
    const String & function_name,
    const FunctionBaseAI::AINamedCollectionConfig & collection,
    const String & model,
    const std::optional<UUID> & user_id)
{
    SipHash hash;
    hash.update(user_id.has_value());
    if (user_id)
        hash.update(user_id->toUnderType());
    hashString(hash, function_name);
    collection.updateHash(hash);
    hashString(hash, model);
    return hash;
}

/// Key of the request for `input` in the `AICallResultCache`.
UInt128 resultCacheKey(const SipHash & request_prefix, std::string_view input)
{
    SipHash hash = request_prefix;
    hashString(hash, input);
    return hash.get128();
}

/// Bytes charged for the heap allocation of `str`, 0 when it is stored inline.
size_t heapBytes(const String & str)
{
    return str.capacity() > String().capacity() ? ::Memory::getActualAllocationSize(str.capacity() + 1) : 0;
}

/// Stores a response the current query received in `cache`. The response becomes the server's: it no longer counts
/// against the query and its user, and is released as the server's, not by the query that evicts it.
std::shared_ptr<AICallResult> setInResultCache(
    AICallResultCache & cache, const UInt128 & key, String text, VectorWithMemoryTracking<Float32> embedding, Float32 score = 0)
{
    auto result = makeServerOwned<AICallResult>();
    result->text = std::move(text);
    result->embedding = std::move(embedding);
    result->score = score;

    /// Outside the blocker, which would flush the memory the thread has not flushed yet to the global tracker only.
    handOverCurrentQueryMemoryToServer(heapBytes(result->text) + result->embedding.capacity() * sizeof(Float32));

    {
        MemoryTrackerBlockerInThread not_charged_to_query_or_user;
        cache.set(key, result);
    }
    return result;
}

void embedTextsWithoutCache(
    const std::shared_ptr<IAIProvider> & provider,
    const String & model,
    UInt64 dimensions,
    const String & function_name,
    const String & query_id,
    const String & initial_query_id,
    const VectorWithMemoryTracking<std::string_view> & inputs,
    size_t max_batch_size,
    size_t max_concurrent_requests,
    const AIRequestPolicy & policy,
    const AIQuotaTrackerPtr & quota,
    FunctionBaseAI::EmbeddingResult & result)
{
    result.embeddings.resize(inputs.size());

    /// Equivalent to (n + max_batch_size - 1) / max_batch_size but can't overflow
    const size_t num_batches = inputs.empty() ? 0 : 1 + (inputs.size() - 1) / max_batch_size;
    const size_t concurrency = std::min(max_concurrent_requests, num_batches);

    /// Batches go out in waves of size `concurrency` and each completed wave is applied before the next
    /// one starts, so at most that many of this call's requests are in flight at a time.
    VectorWithMemoryTracking<std::future<std::optional<AIEmbeddingResponse>>> wave;
    wave.reserve(concurrency);

    /// Wait for all waves to complete on error, so that API-call and request counts are recorded
    /// They were already dispatched and billed either way. A cancelled query does not wait.
    SCOPE_EXIT_SAFE({ drainRequests(wave, *quota); });

    for (size_t wave_begin = 0; wave_begin < num_batches; wave_begin += concurrency)
    {
        const size_t wave_end = std::min(wave_begin + concurrency, num_batches);

        wave.clear();
        /// fire off `concurrency` batches at a time
        for (size_t batch = wave_begin; batch < wave_end; ++batch)
        {
            /// Once the quota is exhausted nothing more is issued, so the batch's slot stays an
            /// empty future and its inputs stay empty.
            if (quota->checkQuotas())
            {
                wave.emplace_back();
                continue;
            }

            const size_t begin = batch * max_batch_size;
            const size_t end = std::min(begin + max_batch_size, inputs.size());

            AIEmbeddingRequest ai_embedding_request;
            ai_embedding_request.model = model;
            ai_embedding_request.dimensions = dimensions;
            ai_embedding_request.function_name = function_name;
            ai_embedding_request.query_id = query_id;
            ai_embedding_request.initial_query_id = initial_query_id;
            ai_embedding_request.inputs.reserve(end - begin);
            for (size_t k = begin; k < end; ++k)
                ai_embedding_request.inputs.emplace_back(inputs[k]);

            wave.push_back(submitAIRequest(provider, std::move(ai_embedding_request), policy, quota));
        }

        /// get the results for our `concurrency` batches
        for (size_t k = 0; k < wave.size(); ++k)
        {
            const size_t begin = (wave_begin + k) * max_batch_size;
            const size_t end = std::min(begin + max_batch_size, inputs.size());

            /// Nothing when no request was issued for this batch, or when it failed and
            /// `ai_function_throw_on_error` is disabled; either way its inputs stay empty.
            std::optional<AIEmbeddingResponse> ai_embedding_response;
            if (wave[k].valid())
                ai_embedding_response = waitForRequest(wave[k], *quota);

            if (!ai_embedding_response)
            {
                result.texts_skipped += end - begin;
                continue;
            }

            chassert(ai_embedding_response->embeddings.size() == end - begin,
                "Number of inputs does not match number of output embeddings");

            for (size_t j = 0; j < ai_embedding_response->embeddings.size(); ++j)
            {
                result.embeddings[begin + j] = std::move(ai_embedding_response->embeddings[j]);
                ++result.texts_embedded;
            }
        }
    }
}
}

void FunctionBaseAI::embedTexts(
    const std::shared_ptr<IAIProvider> & provider,
    const String & model,
    UInt64 dimensions,
    const String & function_name,
    const String & query_id,
    const String & initial_query_id,
    const VectorWithMemoryTracking<std::string_view> & inputs,
    size_t max_batch_size,
    size_t max_concurrent_requests,
    const AIRequestPolicy & policy,
    const AIQuotaTrackerPtr & quota,
    EmbeddingResult & result,
    const AICallResultCachePtr & result_cache,
    const AINamedCollectionConfig & collection,
    const std::optional<UUID> & user_id)
{
    if (!result_cache)
    {
        embedTextsWithoutCache(
            provider, model, dimensions, function_name, query_id, initial_query_id, inputs, max_batch_size, max_concurrent_requests,
            policy, quota, result);
        return;
    }

    UInt64 cache_hits = 0;
    UInt64 cache_misses = 0;
    SCOPE_EXIT({
        ProfileEvents::increment(ProfileEvents::AICallResultCacheHits, cache_hits);
        ProfileEvents::increment(ProfileEvents::AICallResultCacheMisses, cache_misses);
    });

    /// `aiEmbed` and `aiSimilarity` send the same request for a text, so they share its cached embedding.
    SipHash request_prefix = hashRequestPrefix("embedding", collection, model, user_id);
    request_prefix.update(dimensions);

    result.embeddings.resize(inputs.size());

    /// Only the distinct texts that are not in the cache are sent. `miss_of_input` maps an input to its
    /// position in `misses`, or `no_miss` when the cache already had it.
    static constexpr size_t no_miss = std::numeric_limits<size_t>::max();
    VectorWithMemoryTracking<size_t> miss_of_input(inputs.size(), no_miss);
    VectorWithMemoryTracking<std::string_view> misses;
    VectorWithMemoryTracking<UInt128> miss_keys;
    HashMap<UInt128, size_t, UInt128TrivialHash> miss_by_key;

    for (size_t i = 0; i < inputs.size(); ++i)
    {
        const UInt128 key = resultCacheKey(request_prefix, inputs[i]);
        if (auto cached = result_cache->getIfFresh(key))
        {
            result.embeddings[i] = cached->embedding;
            ++result.texts_embedded;
            ++cache_hits;
            continue;
        }

        HashMap<UInt128, size_t, UInt128TrivialHash>::LookupResult it = nullptr;
        bool inserted = false;
        miss_by_key.emplace(key, it, inserted);
        if (inserted)
        {
            it->getMapped() = misses.size();
            misses.push_back(inputs[i]);
            miss_keys.push_back(key);
            ++cache_misses;
        }
        miss_of_input[i] = it->getMapped();
    }

    if (misses.empty())
        return;

    EmbeddingResult miss_result;
    /// On a throw, keep the counts of the requests that completed visible to the caller, as without the cache.
    bool counted = false;
    SCOPE_EXIT({
        if (!counted)
        {
            result.texts_embedded += miss_result.texts_embedded;
            result.texts_skipped += miss_result.texts_skipped;
        }
    });

    embedTextsWithoutCache(
        provider, model, dimensions, function_name, query_id, initial_query_id, misses, max_batch_size, max_concurrent_requests,
        policy, quota, miss_result);

    counted = true;
    /// The first input of each miss was counted as a miss above. A repeat of it in `inputs` is a hit when the
    /// text was embedded, and a miss otherwise, since it got no embedding.
    VectorWithMemoryTracking<UInt8> miss_seen(misses.size(), 0);
    for (size_t i = 0; i < inputs.size(); ++i)
    {
        if (miss_of_input[i] == no_miss)
            continue;

        const size_t miss = miss_of_input[i];
        const bool repeat = miss_seen[miss];
        miss_seen[miss] = 1;

        /// An empty embedding was not embedded (quota exhausted, or a failed request), and is not cached.
        const auto & embedding = miss_result.embeddings[miss];
        if (embedding.empty())
        {
            ++result.texts_skipped;
            if (repeat)
                ++cache_misses;
            continue;
        }
        result.embeddings[i] = embedding;
        ++result.texts_embedded;
        if (repeat)
            ++cache_hits;
    }

    for (size_t k = 0; k < misses.size(); ++k)
    {
        if (!miss_result.embeddings[k].empty())
            setInResultCache(*result_cache, miss_keys[k], {}, std::move(miss_result.embeddings[k]));
    }
}

namespace
{

void rerankBatchesWithoutCache(
    const std::shared_ptr<IAIProvider> & provider,
    const String & model,
    const String & function_name,
    const String & query_id,
    const String & initial_query_id,
    const VectorWithMemoryTracking<FunctionBaseAI::RerankBatch> & batches,
    size_t max_concurrent_requests,
    const AIRequestPolicy & policy,
    const AIQuotaTrackerPtr & quota,
    FunctionBaseAI::RerankResult & result)
{
    result.scores.resize(batches.size());

    const size_t concurrency = std::min(max_concurrent_requests, batches.size());

    /// Same waves as in `embedTexts`: at most `concurrency` of this call's requests are in flight at a time.
    VectorWithMemoryTracking<std::future<std::optional<AIRerankResponse>>> wave;
    wave.reserve(concurrency);

    /// Wait for all waves to complete on error, so that API-call and request counts are recorded
    /// They were already dispatched and billed either way. A cancelled query does not wait.
    SCOPE_EXIT_SAFE({ drainRequests(wave, *quota); });

    for (size_t wave_begin = 0; wave_begin < batches.size(); wave_begin += concurrency)
    {
        const size_t wave_end = std::min(wave_begin + concurrency, batches.size());

        wave.clear();
        for (size_t batch = wave_begin; batch < wave_end; ++batch)
        {
            /// Once the quota is exhausted nothing more is issued, so the batch's slot stays an
            /// empty future and its scores stay empty.
            if (quota->checkQuotas())
            {
                wave.emplace_back();
                continue;
            }

            const auto & rerank_batch = batches[batch];

            AIRerankRequest ai_rerank_request;
            ai_rerank_request.query = String(rerank_batch.query);
            ai_rerank_request.model = model;
            ai_rerank_request.function_name = function_name;
            ai_rerank_request.query_id = query_id;
            ai_rerank_request.initial_query_id = initial_query_id;
            ai_rerank_request.documents.reserve(rerank_batch.documents.size());
            for (const auto & document : rerank_batch.documents)
                ai_rerank_request.documents.emplace_back(document);

            wave.push_back(submitAIRequest(provider, std::move(ai_rerank_request), policy, quota));
        }

        for (size_t k = 0; k < wave.size(); ++k)
        {
            const auto & rerank_batch = batches[wave_begin + k];

            /// Nothing when no request was issued for this batch, or when it failed and
            /// `ai_function_throw_on_error` is disabled; either way its scores stay empty.
            std::optional<AIRerankResponse> ai_rerank_response;
            if (wave[k].valid())
                ai_rerank_response = waitForRequest(wave[k], *quota);

            if (!ai_rerank_response)
            {
                result.documents_skipped += rerank_batch.documents.size();
                continue;
            }

            /// The provider guarantees one result per document, each with a distinct in-range `index`.
            chassert(ai_rerank_response->results.size() == rerank_batch.documents.size(),
                "Number of documents does not match number of rerank results");

            auto & batch_scores = result.scores[wave_begin + k];
            batch_scores.resize(rerank_batch.documents.size());
            for (const auto & rerank_result : ai_rerank_response->results)
            {
                chassert(rerank_result.index < batch_scores.size());
                batch_scores[rerank_result.index] = rerank_result.relevance_score;
            }
            result.documents_scored += rerank_batch.documents.size();
        }
    }
}

}

void FunctionBaseAI::rerankBatches(
    const std::shared_ptr<IAIProvider> & provider,
    const String & model,
    const String & function_name,
    const String & query_id,
    const String & initial_query_id,
    const VectorWithMemoryTracking<RerankBatch> & batches,
    size_t max_concurrent_requests,
    const AIRequestPolicy & policy,
    const AIQuotaTrackerPtr & quota,
    RerankResult & result,
    const AICallResultCachePtr & result_cache,
    const AINamedCollectionConfig & collection,
    const std::optional<UUID> & user_id)
{
    if (!result_cache)
    {
        rerankBatchesWithoutCache(
            provider, model, function_name, query_id, initial_query_id, batches, max_concurrent_requests, policy, quota, result);
        return;
    }

    UInt64 cache_hits = 0;
    UInt64 cache_misses = 0;
    SCOPE_EXIT({
        ProfileEvents::increment(ProfileEvents::AICallResultCacheHits, cache_hits);
        ProfileEvents::increment(ProfileEvents::AICallResultCacheMisses, cache_misses);
    });

    /// A document is cached with its query: the reranker scores each (query, document) pair independently of the
    /// other documents of the request, as `aiRelevance` already relies on to compare scores across requests.
    const SipHash request_prefix = hashRequestPrefix("rerank", collection, model, user_id);

    result.scores.resize(batches.size());

    /// Each batch keeps its cached scores, and sends only the documents that are not in the cache, in one request:
    /// `miss_batches[m]` holds the misses of `batches[batch_of_miss[m]]`, the j-th at position `miss_positions[m][j]`.
    VectorWithMemoryTracking<VectorWithMemoryTracking<Float32>> batch_scores(batches.size());
    VectorWithMemoryTracking<RerankBatch> miss_batches;
    VectorWithMemoryTracking<size_t> batch_of_miss;
    VectorWithMemoryTracking<VectorWithMemoryTracking<size_t>> miss_positions;
    VectorWithMemoryTracking<VectorWithMemoryTracking<UInt128>> miss_keys;

    for (size_t b = 0; b < batches.size(); ++b)
    {
        const auto & batch = batches[b];
        SipHash query_prefix = request_prefix;
        hashString(query_prefix, batch.query);

        auto & scores = batch_scores[b];
        scores.resize(batch.documents.size());
        RerankBatch miss_batch{.query = batch.query, .documents = {}};
        VectorWithMemoryTracking<size_t> positions;
        VectorWithMemoryTracking<UInt128> keys;

        for (size_t d = 0; d < batch.documents.size(); ++d)
        {
            const UInt128 key = resultCacheKey(query_prefix, batch.documents[d]);
            if (auto cached = result_cache->getIfFresh(key))
            {
                scores[d] = cached->score;
                ++cache_hits;
                continue;
            }
            ++cache_misses;
            miss_batch.documents.push_back(batch.documents[d]);
            positions.push_back(d);
            keys.push_back(key);
        }

        if (miss_batch.documents.empty())
        {
            result.scores[b] = std::move(scores);
            result.documents_scored += batch.documents.size();
            continue;
        }

        miss_batches.push_back(std::move(miss_batch));
        batch_of_miss.push_back(b);
        miss_positions.push_back(std::move(positions));
        miss_keys.push_back(std::move(keys));
    }

    if (miss_batches.empty())
        return;

    RerankResult miss_result;
    /// On a throw, keep the counts of the requests that completed visible to the caller, as without the cache.
    bool counted = false;
    SCOPE_EXIT({
        if (!counted)
        {
            result.documents_scored += miss_result.documents_scored;
            result.documents_skipped += miss_result.documents_skipped;
        }
    });

    rerankBatchesWithoutCache(
        provider, model, function_name, query_id, initial_query_id, miss_batches, max_concurrent_requests, policy, quota,
        miss_result);

    counted = true;
    for (size_t m = 0; m < miss_batches.size(); ++m)
    {
        const size_t b = batch_of_miss[m];
        const auto & miss_scores = miss_result.scores[m];

        /// The request of the misses failed or was not sent: the whole batch stays NULL, as without the cache, so
        /// that an entry of `result.scores` is either empty or complete.
        if (miss_scores.empty())
        {
            result.documents_skipped += batches[b].documents.size();
            continue;
        }

        auto & scores = batch_scores[b];
        for (size_t j = 0; j < miss_scores.size(); ++j)
        {
            scores[miss_positions[m][j]] = miss_scores[j];
            setInResultCache(*result_cache, miss_keys[m][j], {}, {}, miss_scores[j]);
        }
        result.scores[b] = std::move(scores);
        result.documents_scored += batches[b].documents.size();
    }
}

ColumnPtr FunctionBaseAI::executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const
{
    /// Before resolving the credentials: their validation errors must not reveal a named collection.
    checkHasUser(getContext());

    const auto & settings = getContext()->getSettingsRef();
    auto params = resolveAIParams(getContext(), arguments, allParams(), settings[Setting::ai_function_text_default_credentials]);

    String model = params.getString("model");
    UInt64 max_tokens = params.getUInt("max_tokens");
    float temperature = static_cast<float>(params.getFloat("temperature"));

    /// Row-independent validation must run before the zero-row fast path so malformed constant
    /// arguments fail consistently regardless of source size.
    checkSanityBeforeExecuteImpl(arguments, result_type, input_rows_count);
    String system_prompt = sanitizeForModel(buildSystemPrompt(arguments, params));
    auto response_format = buildResponseFormat(arguments);

    /// Shared with the submitted requests so each one is self-contained and nothing dangles even
    /// if this call stops waiting for a future it handed out.
    std::shared_ptr<IAIProvider> provider = createAIProvider(
        getContext(), params.collection.provider, params.collection.endpoint, params.collection.api_key, params.collection.api_version);
    if (!provider->supportsChat())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "AI provider '{}' does not support chat completions", params.collection.provider);

    if (input_rows_count == 0)
        return result_type->createColumn();

    /// A Nullable prompt can arrive as `ColumnNullable` or as `ColumnConst(ColumnNullable)` (e.g. `NULL::Nullable(String)`).
    /// `convertToFullColumnIfConst` unwraps the latter into the former, so a single null-map path handles both.
    ColumnPtr prompt_column;
    const ColumnNullable * prompt_nullable = nullptr;
    if (arguments[0].type->isNullable())
    {
        prompt_column = arguments[0].column->convertToFullColumnIfConst();
        prompt_nullable = typeid_cast<const ColumnNullable *>(prompt_column.get());
    }

    /// Shared across every AI function call in the query
    auto quota_tracker = getContext()->getAIQuotaTracker();

    const auto policy = makeRequestPolicy(getContext());

    const String query_id = getContext()->getCurrentQueryId();
    const String & initial_query_id = getContext()->getClientInfo().initial_query_id;

    /// A non-zero `temperature` asks the model for a new sample with every request, so such requests are neither
    /// answered from the cache nor stored in it.
    auto result_cache = temperature > 0 ? nullptr : getResultCache(getContext());

    /// The other arguments are constant, so the requests of this call differ only in the user message.
    SipHash request_prefix;
    if (result_cache)
    {
        request_prefix = hashRequestPrefix(getName(), params.collection, model, getContext()->getUserID());
        request_prefix.update(temperature);
        request_prefix.update(max_tokens);
        hashString(request_prefix, system_prompt);
        const bool has_response_format = static_cast<bool>(response_format);
        request_prefix.update(has_response_format);
        if (has_response_format)
        {
            std::ostringstream format_stream; /// STYLE_CHECK_ALLOW_STD_STRING_STREAM
            response_format->stringify(format_stream);
            hashString(request_prefix, format_stream.str());
        }
    }

    auto result_col = removeNullable(result_type)->createColumn();
    auto null_map_col = prompt_nullable ? ColumnUInt8::create(input_rows_count, static_cast<UInt8>(0)) : nullptr;

    UInt64 rows_processed = 0;
    UInt64 rows_skipped = 0;
    UInt64 cache_hits = 0;
    UInt64 cache_misses = 0;

    /// Increment ProfileEvents counters upon destruction, to avoid underreporting on error.
    /// The per-request counters (`AIAPICalls`, `AIInputTokens`, `AIOutputTokens`) are incremented by
    /// the submitted requests as they complete.
    SCOPE_EXIT({
        ProfileEvents::increment(ProfileEvents::AIRowsProcessed, rows_processed);
        ProfileEvents::increment(ProfileEvents::AIRowsSkipped, rows_skipped);
        ProfileEvents::increment(ProfileEvents::AICallResultCacheHits, cache_hits);
        ProfileEvents::increment(ProfileEvents::AICallResultCacheMisses, cache_misses);
    });

    const size_t concurrency = std::min<UInt64>(settings[Setting::ai_function_max_concurrent_requests_per_thread].value, input_rows_count);

    /// Requests go out in waves of `concurrency` rows, and each completed wave is applied to the
    /// result column in row order. A wave waits for its slowest request before the next one starts,
    /// which gives up a little throughput next to a sliding window, but keeps row ordering, quota
    /// accounting and error propagation identical to issuing the requests one at a time.
    VectorWithMemoryTracking<std::future<std::optional<AIResponse>>> wave;
    wave.reserve(concurrency);

    /// Used only with `result_cache`, per row of the current wave: the key of its request, its response (found in
    /// the cache, or received in this wave), and the row of this wave that sent the same request.
    static constexpr size_t no_row = std::numeric_limits<size_t>::max();
    VectorWithMemoryTracking<UInt128> wave_keys;
    VectorWithMemoryTracking<std::shared_ptr<AICallResult>> wave_results;
    VectorWithMemoryTracking<size_t> wave_same_as;
    HashMap<UInt128, size_t, UInt128TrivialHash> wave_sent_keys;

    /// Wait for all waves to complete on error, so that API-call and request counts are recorded
    /// They were already dispatched and billed either way. A cancelled query does not wait.
    SCOPE_EXIT_SAFE({ drainRequests(wave, *quota_tracker); });

    for (size_t wave_begin = 0; wave_begin < input_rows_count; wave_begin += concurrency)
    {
        const size_t wave_end = std::min(wave_begin + concurrency, input_rows_count);

        wave.clear();
        if (result_cache)
        {
            wave_keys.assign(wave_end - wave_begin, UInt128{});
            wave_results.assign(wave_end - wave_begin, nullptr);
            wave_same_as.assign(wave_end - wave_begin, no_row);
            wave_sent_keys.clear();
        }

        for (size_t row = wave_begin; row < wave_end; ++row)
        {
            const size_t slot = row - wave_begin;

            /// A NULL prompt produces NULL without a request, so the row's slot stays an empty future.
            if (prompt_nullable && prompt_nullable->isNullAt(row))
            {
                wave.emplace_back();
                continue;
            }

            String user_message = sanitizeForModel(buildUserMessage(arguments, row));

            /// A repeated request is not sent again: it takes the cached response, or the response of the row
            /// of this wave that sent it. This does not count against the quota.
            if (result_cache)
            {
                wave_keys[slot] = resultCacheKey(request_prefix, user_message);
                wave_results[slot] = result_cache->getIfFresh(wave_keys[slot]);
                if (wave_results[slot])
                {
                    ++cache_hits;
                    wave.emplace_back();
                    continue;
                }

                /// A duplicate of a request sent earlier in this wave: its response has not been received yet, so it is not
                /// in the cache. This row takes that response when it arrives, and is counted then.
                if (const auto * sent = wave_sent_keys.find(wave_keys[slot]))
                {
                    wave_same_as[slot] = sent->getMapped();
                    wave.emplace_back();
                    continue;
                }

                ++cache_misses;
            }

            /// Once the quota is exhausted a row keeps its default value without a request.
            if (quota_tracker->checkQuotas())
            {
                wave.emplace_back();
                continue;
            }

            if (result_cache)
                wave_sent_keys[wave_keys[slot]] = slot;

            AIChatRequest ai_request;
            ai_request.system_prompt = system_prompt;
            ai_request.user_message = std::move(user_message);
            ai_request.response_format = response_format;
            ai_request.model = model;
            ai_request.temperature = temperature;
            ai_request.max_tokens = max_tokens;
            ai_request.function_name = getName();
            ai_request.query_id = query_id;
            ai_request.initial_query_id = initial_query_id;

            wave.push_back(submitAIRequest(provider, std::move(ai_request), policy, quota_tracker));
        }

        for (size_t k = 0; k < wave.size(); ++k)
        {
            const size_t row = wave_begin + k;

            /// A NULL prompt produces NULL without a request.
            if (prompt_nullable && prompt_nullable->isNullAt(row))
            {
                result_col->insertDefault();
                null_map_col->getData()[row] = 1;
                continue;
            }

            /// A repeated request, see above. When the row that sent it got no response, neither does this one,
            /// and it counts as a miss.
            if (result_cache && (wave_results[k] || wave_same_as[k] != no_row))
            {
                const bool repeat_in_wave = wave_same_as[k] != no_row;
                const auto & cached = repeat_in_wave ? wave_results[wave_same_as[k]] : wave_results[k];
                if (cached)
                {
                    insertProcessedResult(*result_col, postProcessResponse(arguments, cached->text));
                    ++rows_processed;
                    if (repeat_in_wave)
                        ++cache_hits;
                }
                else
                {
                    result_col->insertDefault();
                    ++rows_skipped;
                    ++cache_misses;
                }
                continue;
            }

            /// Nothing when no request was issued because the API-call quota was exhausted, or when
            /// the request failed and `ai_function_throw_on_error` is disabled; either way the row
            /// keeps its default value.
            std::optional<AIResponse> ai_response;
            if (wave[k].valid())
                ai_response = waitForRequest(wave[k], *quota_tracker);

            if (!ai_response)
            {
                result_col->insertDefault();
                ++rows_skipped;
                continue;
            }

            String & response = ai_response->result;
            if (response_format) /// Some models output whitespace around a structured reply
                response = String(trimWhitespace(response));
            String processed = postProcessResponse(arguments, response);
            insertProcessedResult(*result_col, processed);
            ++rows_processed;

            if (result_cache)
            {
                /// The response is stored after the whitespace trimming above but before post-processing, which a cache
                /// hit applies again.
                wave_results[k] = setInResultCache(*result_cache, wave_keys[k], std::move(response), {});
            }
        }
    }

    if (result_type->isNullable())
    {
        if (!null_map_col)
            null_map_col = ColumnUInt8::create(input_rows_count, static_cast<UInt8>(0));
        return ColumnNullable::create(std::move(result_col), std::move(null_map_col));
    }
    return result_col;
}

}
