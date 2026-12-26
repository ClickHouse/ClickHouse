#pragma once

#include <Functions/IFunction.h>
#include <Functions/FunctionAccessCheck.h>
#include <Functions/FunctionFactory.h>
#include <Functions/AI/IAIProvider.h>
#include <Functions/AI/AIQuotaTracker.h>
#include <Functions/AI/AIRequestExecutor.h>
#include <Functions/AI/AICallResultCache.h>
#include <DataTypes/DataTypeNullable.h>
#include <Interpreters/Context.h>
#include <Core/Field.h>

#include <functional>
#include <map>
#include <optional>
#include <string_view>
#include <vector>

class SipHash;

namespace DB
{

/// Many older models reject values above 4096, which is why it was chosen.
static constexpr UInt64 DEFAULT_AI_MAX_TOKENS = 4096;

/// Logical type of an AI-function parameter. The parameter map is `Map(String, String)`, so every
/// value arrives as a `String`; the kind tells the resolver how to parse each one into its real type
/// (and how to read the same key from a named collection).
enum class AIParamKind
{
    String,
    Float,
    UInt,
};

/// Declarative description of one parameter an AI function accepts in its trailing
/// `Map(String, String)` argument. Each function declares its own params; `FunctionBaseAI`
/// contributes the common ones (`credentials`, `model`, `max_tokens`).
struct AIParamSpec
{
    std::string_view name;
    AIParamKind kind;
    /// `std::nullopt` => required: the resolver throws if the key is absent everywhere.
    std::optional<Field> default_value;
    /// When true, a missing map key falls back to the same-named field of the named collection
    /// before falling back to `default_value` (e.g. `model`, `max_tokens`).
    bool inherit_from_collection = false;
};

/// Small, short-lived config containers (a handful of entries, not user-data-scaled), so the
/// default allocator is fine and a memory-tracking variant would add nothing.
using AIParamSpecs = std::vector<AIParamSpec>; // STYLE_CHECK_ALLOW_STD_CONTAINERS
using AIParamValues = std::map<String, Field, std::less<>>; // STYLE_CHECK_ALLOW_STD_CONTAINERS

class FunctionBaseAI : public IFunction
{
public:
    FunctionBaseAI(ContextPtr context_, AccessType access_type_) : context(context_), access_check(context_), access_type(access_type_) {}

    /// The privilege first: a user without it gets `ACCESS_DENIED` also where `throwIfNotAllowed` would throw.
    void checkAccessOnBuild() const override
    {
        access_check.check(access_type);
        throwIfNotAllowed(context, getName());
    }

    [[nodiscard]] bool isStateful() const override { return true; }
    [[nodiscard]] bool isDeterministic() const override { return false; }
    [[nodiscard]] bool isDeterministicInScopeOfQuery() const override { return false; }
    [[nodiscard]] bool isSuitableForConstantFolding() const override { return false; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo &) const override { return true; }
    [[nodiscard]] bool isExpensive() const override { return true; }
    /// Handle Nullable cols explicitly, since setting this to true may call functions with arbitrary input values
    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return false; }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override;

    /// Helpers for nullable col handling

    static bool isStringOrNullableString(const IDataType & type)
    {
        if (isString(type))
            return true;
        if (const auto * nullable = typeid_cast<const DataTypeNullable *>(&type))
            return isString(*nullable->getNestedType());
        return false;
    }

    static DataTypePtr wrapReturnTypeForNullablePrompt(const ColumnsWithTypeAndName & arguments, size_t prompt_idx, DataTypePtr inner)
    {
        if (arguments[prompt_idx].type->isNullable())
            return makeNullable(inner);
        else
            return inner;
    }

    /// Connection fields read from the named collection. `model` is resolved separately as a
    /// parameter (it may be overridden via the map), so it is not part of the connection config.
    struct AINamedCollectionConfig
    {
        String collection_name;
        String provider;
        String endpoint;
        SecretString api_key;
        String api_version;
        HTTPHeaderEntries headers;
        /// The `openai` provider sends the output limit as `max_completion_tokens` instead of `max_tokens`.
        bool use_max_completion_tokens = false;

        /// Adds the fields that decide where a request goes and on whose behalf: provider, endpoint, API version
        /// API key and request headers. The collection name is left out, so collections with the same connection share responses.
        void updateHash(SipHash & hash) const;
    };

    /// Resolved parameters for one AI-function call: the named-collection connection config plus the
    /// per-parameter values (map override -> named collection -> declared default). Only keys that
    /// resolved to a value are present; `has` distinguishes "absent" from "set to empty string".
    struct AIParams
    {
        AINamedCollectionConfig collection;
        AIParamValues values;

        [[nodiscard]] bool has(std::string_view key) const { return values.contains(key); }

        [[nodiscard]] String getString(std::string_view key) const;
        [[nodiscard]] Float64 getFloat(std::string_view key) const;
        [[nodiscard]] UInt64 getUInt(std::string_view key) const;
    };

    /// Type validator for the optional trailing parameter argument: a `Map(String, String)`.
    static bool isStringToStringMap(const IDataType & type);

    /// Resolve the trailing `Map(String, String)` argument (if any) against `spec`:
    ///  - reject any map key not declared in `spec`;
    ///  - resolve `credentials` (map key -> `default_credentials` -> throw), then load and
    ///    access-check the named collection and validate `provider`/`endpoint`;
    ///  - resolve every other spec entry: map override -> (if `inherit_from_collection`) named
    ///    collection field -> `default_value` -> throw when required and absent.
    static AIParams resolveAIParams(
        const ContextPtr & context,
        const ColumnsWithTypeAndName & arguments,
        const AIParamSpecs & spec,
        const String & default_credentials);

    /// Parameters common to every AI function. Function-specific params are appended by `functionParams`.
    static AIParamSpecs commonParams();

    /// Read the `ai_function_*` settings that govern how one provider request runs. The same policy
    /// applies to every request the query issues.
    static AIRequestPolicy makeRequestPolicy(const ContextPtr & context);

    /// Parameters accepted by the embedding functions (`aiEmbed`, `aiSimilarity`) in their optional trailing
    /// `Map(String, String)` argument. Unlike the text functions, they take no `max_tokens`, and `model` is a
    /// required positional argument (not read from the map or the named collection). `dimensions` requests a
    /// target vector size when the model supports it.
    static AIParamSpecs embeddingParams();

    /// Throws if the context has no user. Background work (merges, mutations, `Buffer` flushes) evaluates
    /// expressions with such a context, which has full access, so the privilege checks do not apply to it.
    static void checkHasUser(const ContextPtr & context);

    /// Throws if `allow_ai_functions` is disabled, or if the context analyzes expressions that are executed in the
    /// background (mutations, expressions stored in a table definition), where `checkHasUser` throws.
    /// Otherwise records the function as a `DistributedPlanLocalObject`, because a worker task of `make_distributed_plan` has no user.
    static void throwIfNotAllowed(const ContextPtr & context, std::string_view function_name);

    /// Result of `embedTexts`. `embeddings` is aligned 1:1 with the `inputs` argument of `embedTexts`. An
    /// entry is empty when that input was not embedded (quota exceeded, or a failed request with
    /// `ai_function_throw_on_error` disabled).
    struct EmbeddingResult
    {
        VectorWithMemoryTracking<VectorWithMemoryTracking<Float32>> embeddings;
        UInt64 texts_embedded = 0;
        UInt64 texts_skipped = 0;
    };

    /// Embed a flat list of already-filtered (non-null, non-empty) texts, reusing the shared batching
    /// and quota logic. Inputs are grouped into batches of up to `max_batch_size` per HTTP call, and
    /// up to `max_concurrent_requests` of those calls are in flight at once.
    /// Accumulates into `result`, so the waves completed before a throw stay visible to the caller.
    /// When `result_cache` is set, a text found in it, or repeated in `inputs`, is not sent again. `collection`
    /// and `user_id` are part of the cache key.
    static void embedTexts(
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
        const std::optional<UUID> & user_id);

    /// The server's `AICallResultCache`, or null when `use_ai_call_result_cache` is disabled or the
    /// cache has size 0.
    static AICallResultCachePtr getResultCache(const ContextPtr & context);

    /// One reranking request: `documents` scored against `query`. Views into the caller's columns, which
    /// must stay valid during `rerankBatches`; the request copies them.
    struct RerankBatch
    {
        std::string_view query;
        VectorWithMemoryTracking<std::string_view> documents;
    };

    /// Result of `rerankBatches`. `scores` is aligned 1:1 with the `batches` argument of `rerankBatches`,
    /// and each non-empty entry with that batch's `documents`. An entry is empty when its batch was not
    /// scored (quota exceeded, or a failed request with `ai_function_throw_on_error` disabled).
    struct RerankResult
    {
        VectorWithMemoryTracking<VectorWithMemoryTracking<Float32>> scores;
        UInt64 documents_scored = 0;
        UInt64 documents_skipped = 0;
    };

    /// Score each batch with one reranking request, with up to `max_concurrent_requests` requests in
    /// flight at once. Accumulates into `result`, so the waves completed before a throw stay visible to
    /// the caller.
    static void rerankBatches(
        const std::shared_ptr<IAIProvider> & provider,
        const String & model,
        const String & function_name,
        const String & query_id,
        const String & initial_query_id,
        const VectorWithMemoryTracking<RerankBatch> & batches,
        size_t max_concurrent_requests,
        const AIRequestPolicy & policy,
        const AIQuotaTrackerPtr & quota,
        RerankResult & result);

protected:
    ContextPtr context;
    [[nodiscard]] ContextPtr getContext() const { return context; }

    /// Function-specific parameters accepted in the trailing `Map(String, String)` argument, on top
    /// of `commonParams`. Each entry carries its own default (or is required). Default: none.
    [[nodiscard]] virtual AIParamSpecs functionParams() const { return {}; }

    /// Performs additional validation of the input arguments.
    virtual void checkSanityBeforeExecuteImpl(const ColumnsWithTypeAndName & /*arguments*/, const DataTypePtr & /*result_type*/, size_t /*input_rows_count*/) const {}

    /// A system prompt  applies to each request. AI funcs will probably want to provide a default on a per-function basis.
    [[nodiscard]] virtual String buildSystemPrompt(const ColumnsWithTypeAndName & arguments, const AIParams & params) const = 0;

    /// The user prompt is appended to the system prompt, this is usually what is contained in each row.
    [[nodiscard]] virtual String buildUserMessage(const ColumnsWithTypeAndName & arguments, size_t row) const = 0;

    /// How the response should be formatted. Different AI providers treat this differently. OpenAI-like providers have a specific field
    /// for the response format, while Anthropic does not but it can be approximated with a tool-use pattern, see AnthropicProvider.h/cpp
    [[nodiscard]] virtual Poco::JSON::Object::Ptr buildResponseFormat(const ColumnsWithTypeAndName & /*arguments*/) const { return nullptr; }

    [[nodiscard]] virtual String postProcessResponse(const ColumnsWithTypeAndName & /*arguments*/, const String & raw_response) const
    {
        return raw_response;
    }

    /// Insert a post-processed provider response into the result column.
    /// Default appends the string as-is (`ColumnString`); subclasses may parse into other types
    /// (e.g. `aiFilter` → `UInt8`). The result column itself is created from `result_type`.
    virtual void insertProcessedResult(IColumn & column, const String & processed) const;

private:
    /// Full parameter spec for this function: `commonParams` followed by `functionParams`.
    [[nodiscard]] AIParamSpecs allParams() const;

    FunctionAccessCheck access_check;
    AccessType access_type;
};

}
