#pragma once

#include <Core/ColumnWithTypeAndName.h>
#include <Functions/CastOverloadResolver.h>
#include <Common/PODArray_fwd.h>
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
    std::map<std::tuple<CastType, String, String>, FunctionBasePtr> impl;
    mutable std::mutex mutex;
public:
    template <typename Getter>
    FunctionBasePtr getOrSet(CastType cast_type, const String & from, const String & to, Getter && getter)
    {
        std::lock_guard lock{mutex};
        auto key = std::forward_as_tuple(cast_type, from, to);
        auto it = impl.find(key);
        if (it == impl.end())
            it = impl.emplace(key, getter()).first;
        return it->second;
    }
};

ColumnPtr castColumn(const ColumnWithTypeAndName & arg, const DataTypePtr & type, InternalCastFunctionCache * cache = nullptr);
/// Like `castColumn`, but named tuples are matched by name even when they have no element name in common.
ColumnPtr castColumnMatchingTupleElementsByName(const ColumnWithTypeAndName & arg, const DataTypePtr & type, bool case_insensitive = false);
ColumnPtr castColumnAccurate(const ColumnWithTypeAndName & arg, const DataTypePtr & type, InternalCastFunctionCache * cache = nullptr);
/// The cast of an implicit conversion to the common type of a comparison. When the type holds a `FixedString(N, 'representation')`,
/// a text that is not valid raises an error, and a real NULL stays a NULL: a plain `CAST` to `Nullable` would turn the invalid text into
/// a NULL, which then matches another NULL. Any other type uses the plain `CAST`.
ColumnPtr castColumnToCommonType(const ColumnWithTypeAndName & arg, const DataTypePtr & type);
ColumnPtr castColumnAccurateOrNull(const ColumnWithTypeAndName & arg, const DataTypePtr & type, InternalCastFunctionCache * cache = nullptr);
/// Cast to `type` the rows of `arg` where `selected` is 1, and leave the default value of `type` in the other rows. A conditional function
/// evaluates a branch only for the rows that take it, and the other rows hold a placeholder. The conversion of a text to a
/// `FixedString(N, 'representation')` raises an error on the empty placeholder, so convert only the rows that the result takes.
/// Any other type uses `castColumn` for all rows, as the conversion of a placeholder is harmless.
ColumnPtr castColumnForSelectedRows(const ColumnWithTypeAndName & arg, const DataTypePtr & type, const PaddedPODArray<UInt8> & selected);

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
/// one function call. Not thread-safe. A type that holds a `FixedString(N, 'representation')` is cast like `castColumnToCommonType`.
class CastColumnToType
{
public:
    explicit CastColumnToType(DataTypePtr type_);

    ColumnPtr operator()(const ColumnWithTypeAndName & arg);

private:
    /// The wrappers of a prepared `CAST` read the `FunctionCast` that created it.
    struct PreparedCast
    {
        FunctionBasePtr function;
        ExecutableFunctionPtr executable;
    };

    DataTypePtr type;
    bool exact_text_representation;
    ColumnWithTypeAndName type_name;
    UnorderedMapWithMemoryTracking<String, PreparedCast> casts;
};

}
