#pragma once

#include <Core/ColumnWithTypeAndName.h>
#include <Functions/CastOverloadResolver.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

#include <mutex>
#include <tuple>

namespace DB
{

class IFunctionBase;
using FunctionBasePtr = std::shared_ptr<const IFunctionBase>;
class IExecutableFunction;
using ExecutableFunctionPtr = std::shared_ptr<IExecutableFunction>;

struct InternalCastFunctionCache
{
private:
    /// Maps <cast_type, from_type, to_type> -> cast functions
    /// Doesn't own key, never refer to key after inserted
    std::map<std::tuple<CastType, String, String, bool>, FunctionBasePtr> impl;
    mutable std::mutex mutex;
public:
    template <typename Getter>
    FunctionBasePtr getOrSet(CastType cast_type, const String & from, const String & to, bool fixed_string_to_string_strip_trailing_zeros, Getter && getter)
    {
        std::lock_guard lock{mutex};
        auto key = std::forward_as_tuple(cast_type, from, to, fixed_string_to_string_strip_trailing_zeros);
        auto it = impl.find(key);
        if (it == impl.end())
            it = impl.emplace(key, getter()).first;
        return it->second;
    }
};

/// The cast runs without a query context. `fixed_string_to_string_strip_trailing_zeros` stands for the setting
/// `cast_fixed_string_to_string_strip_trailing_zeros`, for the callers that have to follow it.
ColumnPtr castColumn(
    const ColumnWithTypeAndName & arg,
    const DataTypePtr & type,
    InternalCastFunctionCache * cache = nullptr,
    bool fixed_string_to_string_strip_trailing_zeros = false);
/// The cast takes the settings of the query `context` holds, as the one the query plan adds does.
ColumnPtr castColumn(const ColumnWithTypeAndName & arg, const DataTypePtr & type, const ContextPtr & context);
/// For the input format readers, which have no context.
ColumnPtr castColumn(const ColumnWithTypeAndName & arg, const DataTypePtr & type, const InternalCastSettings & internal_settings);
ColumnPtr castColumnAccurate(const ColumnWithTypeAndName & arg, const DataTypePtr & type, InternalCastFunctionCache * cache = nullptr);
ColumnPtr castColumnAccurate(const ColumnWithTypeAndName & arg, const DataTypePtr & type, const InternalCastSettings & internal_settings);
ColumnPtr castColumnAccurateOrNull(const ColumnWithTypeAndName & arg, const DataTypePtr & type, InternalCastFunctionCache * cache = nullptr);

/// Accurately cast the non-NULL rows of a materialized column to a non-nullable type. The NULL rows are those
/// of `getOuterNullMap`, and a column without them converts as a whole. Preserve row positions and leave
/// unspecified values at the skipped rows. The caller must retain the source null map to distinguish those
/// values from the converted non-NULL values.
ColumnPtr castColumnAccurateSkipNulls(
    const ColumnWithTypeAndName & arg, const DataTypePtr & type, InternalCastFunctionCache * cache = nullptr);

/// The same with `castColumnAccurateOrNull`: return a `Nullable(type)` column whose NULLs are the non-NULL
/// rows that do not convert. The skipped rows are not NULL.
ColumnPtr castColumnAccurateOrNullSkipNulls(
    const ColumnWithTypeAndName & arg, const DataTypePtr & type, InternalCastFunctionCache * cache = nullptr);

/// Casts columns to `type` like `castColumn`, with one `CAST` built and prepared per source type: for the columns of
/// one function call. Not thread-safe. `fixed_string_to_string_strip_trailing_zeros` is as for `castColumn`.
class CastColumnToType
{
public:
    explicit CastColumnToType(DataTypePtr type_, const InternalCastSettings & internal_settings_ = {});

    ColumnPtr operator()(const ColumnWithTypeAndName & arg);

private:
    /// The wrappers of a prepared `CAST` read the `FunctionCast` that created it.
    struct PreparedCast
    {
        FunctionBasePtr function;
        ExecutableFunctionPtr executable;
    };

    DataTypePtr type;
    InternalCastSettings internal_settings;
    ColumnWithTypeAndName type_name;
    UnorderedMapWithMemoryTracking<String, PreparedCast> casts;
};

}
