#pragma once

#include "config.h"

#if USE_SUBSTRAIT

#include <algorithm>
#include <array>
#include <memory>
#include <optional>
#include <string_view>
#include <DataTypes/IDataType.h>
#include <Processors/QueryPlan/Substrait/SubstraitCommon.h>
#include <base/defines.h>
#include <substrait/type.pb.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

/// The Substrait types that the serializer emits, the conversion of DataTypePtr to them, and the schema of converted columns.

namespace DB
{

/// A Substrait type. The serializer works with this value and writes the protobuf message only into the plan.
class SubstraitType
{
public:
    enum class Kind : uint8_t
    {
        Bool,
        I8,
        I16,
        I32,
        I64,
        /// The types of the unsigned integers extension.
        U8,
        U16,
        U32,
        U64,
        Fp32,
        Fp64,
        String,
        Date,
        UUID,
        /// The kinds with parameters.
        FixedBinary,
        Decimal,
        List,
    };

    static constexpr std::array signed_integer_kinds{Kind::I8, Kind::I16, Kind::I32, Kind::I64};
    static constexpr std::array unsigned_integer_kinds{Kind::U8, Kind::U16, Kind::U32, Kind::U64};
    static constexpr std::array float_kinds{Kind::Fp32, Kind::Fp64};

    /// A type of a kind without parameters.
    SubstraitType(Kind kind_, bool nullable_);

    static SubstraitType fixedBinary(Int32 length, bool nullable);
    static SubstraitType decimal(Int32 precision, Int32 scale, bool nullable);
    static SubstraitType list(SubstraitType element, bool nullable);

    [[nodiscard]] Kind getKind() const { return kind; }
    [[nodiscard]] bool isFloat() const { return std::ranges::contains(float_kinds, kind); }
    [[nodiscard]] bool hasPortableOrder() const; /// NULL and NaN aside, whether every engine orders the values as ClickHouse does.

    [[nodiscard]] bool isNullable() const { return nullable; }
    void setNullable(bool nullable_) { nullable = nullable_; }

    [[nodiscard]] Int32 getDecimalPrecision() const
    {
        chassert(kind == Kind::Decimal);
        return precision;
    }

    [[nodiscard]] Int32 getDecimalScale() const
    {
        chassert(kind == Kind::Decimal);
        return scale;
    }

    /// The name of a kind in a function signature, for example `i64` in `add:i64_i64`. An unsigned type is `u!u64`.
    /// The parameters of a kind are not part of the name.
    [[nodiscard]] static std::string_view signatureName(Kind kind);
    [[nodiscard]] std::string_view signatureName() const { return signatureName(kind); }

    /// Kind, parameters and nullability are the same.
    [[nodiscard]] bool operator==(const SubstraitType & other) const;

    /// The same, but one type can be nullable and the other not. The elements of lists still have to agree in nullability.
    [[nodiscard]] bool equalsIgnoringNullability(const SubstraitType & other) const;

    /// The protobuf message of the type. A type of an extension is declared in `extensions`.
    [[nodiscard]] substrait::Type toProto(SubstraitPlanExtensions & extensions) const;

private:
    SubstraitType() = default;

    Kind kind = Kind::Bool;
    bool nullable = false;
    Int32 length = 0; /// FixedBinary
    Int32 precision = 0; /// Decimal
    Int32 scale = 0; /// Decimal
    std::shared_ptr<const SubstraitType> element; /// List
};

/// Maps a ClickHouse type to its exact (never approximate!) Substrait representation. The error is the blocking reason.
SubstraitResult<SubstraitType> convertTypeToSubstrait(const DataTypePtr & type);

/// The argument types in the declaration of a Substrait function. Nothing stands for `any`.
using SubstraitDeclaredArguments = VectorWithMemoryTracking<std::optional<SubstraitType::Kind>>;

/// Whether a function that declares `declared` for an argument takes a value of type `actual` there.
inline bool substraitArgumentFits(const std::optional<SubstraitType::Kind> & declared, const SubstraitType & actual)
{
    return !declared || *declared == actual.getKind();
}

/// The name that identifies one implementation of a function, for example `add:i64_i64`.
String substraitFunctionSignature(std::string_view name, const SubstraitDeclaredArguments & arguments);

struct SubstraitColumn
{
    String name;
    SubstraitType type;
};

/// The columns a converted subtree produces, in order. The Substrait-side mirror of the step's output header.
/// Parents use it to resolve names into positions. ClickHouse references columns by name, Substrait by position.
/// A type here is what the conversion emitted, which is not always derivable from the ClickHouse type.
class SubstraitSchema
{
public:
    /// On duplicate names, gives the first position.
    [[nodiscard]] std::optional<size_t> positionByName(const String & name) const
    {
        if (const auto it = positions.find(name); it != positions.end())
            return it->second;
        return {};
    }

    [[nodiscard]] size_t size() const { return columns.size(); }
    [[nodiscard]] const SubstraitColumn & operator[](size_t position) const { return columns[position]; }
    [[nodiscard]] auto begin() const { return columns.begin(); }
    [[nodiscard]] auto end() const { return columns.end(); }

    void append(String name, SubstraitType type)
    {
        positions.try_emplace(name, columns.size());
        columns.push_back({std::move(name), std::move(type)});
    }

    void appendAll(const SubstraitSchema & other)
    {
        for (const auto & column : other)
            append(column.name, column.type);
    }

private:
    VectorWithMemoryTracking<SubstraitColumn> columns;
    UnorderedMapWithMemoryTracking<String, size_t> positions;
};

}

#endif
