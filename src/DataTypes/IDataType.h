#pragma once

#include <Core/Names.h>
#include <Core/TypeId.h>
#include <Common/COW.h>
#include <DataTypes/IDataType_fwd.h>
#include <DataTypes/Serializations/SerializationSubstream.h>
#include <Core/Types.h>
#include <Common/typeid_cast.h>
#include <base/demangle.h>

#include <atomic>
#include <memory>
#include <optional>

#include <boost/noncopyable.hpp>
#include <fmt/format.h>

class SipHash;

namespace DB
{

struct DataTypeCustomDesc;
using DataTypeCustomDescPtr = std::unique_ptr<DataTypeCustomDesc>;
class IDataTypeCustomName;
using DataTypeCustomNamePtr = std::unique_ptr<const IDataTypeCustomName>;

class ReadBuffer;
class WriteBuffer;

struct FormatSettings;

class IColumn;
using ColumnPtr = COW<IColumn>::Ptr;
using MutableColumnPtr = COW<IColumn>::MutablePtr;

class ColumnConst;
using ColumnConstPtr = COW<IColumn>::immutable_ptr<ColumnConst>;
using MutableColumnConstPtr = COW<IColumn>::mutable_ptr<ColumnConst>;

class Field;

struct NameAndTypePair;

class SerializationInfo;
using SerializationInfoPtr = std::shared_ptr<const SerializationInfo>;
using MutableSerializationInfoPtr = std::shared_ptr<SerializationInfo>;
struct SerializationInfoSettings;

/** Properties of data type.
  *
  * Contains methods for getting serialization instances.
  * One data type may have different serializations, which can be chosen
  * dynamically before reading or writing, according to information about
  * column content (see `getSerialization` methods).
  *
  * Implementations of this interface represent a data type (example: UInt8)
  *  or parametric family of data types (example: Array(...)).
  *
  * DataType is totally immutable object. You can always share them.
  */
class IDataType : private boost::noncopyable
{
public:
    IDataType();
    virtual ~IDataType();

    /// Compile time flag. If false, then if C++ types are the same, then SQL types are also the same.
    /// Example: DataTypeString is not parametric: thus all instances of DataTypeString are the same SQL type.
    /// Example: DataTypeFixedString is parametric: different instances of DataTypeFixedString may be different SQL types.
    /// Place it in descendants:
    /// static constexpr bool is_parametric = false;

    /// Name of data type (examples: UInt64, Array(String)).
    String getName() const;

    String getPrettyName(size_t indent = 0) const;

    DataTypePtr getPtr() const { return DataTypePtr(this); }

    /// Returns the normalized form of the current type, currently handling the
    /// conversion of named tuples to unnamed tuples.
    ///
    /// This is useful for converting aggregate states into a normalized form with
    /// normalized argument types. E.g, `AggregateFunction(uniq, Tuple(a int, b int))`
    /// should be convertible to `AggregateFunction(uniq, Tuple(int, int))`, as both
    /// have same memory layouts for state representation and the same serialization.
    virtual DataTypePtr getNormalizedType() const { return getPtr(); }

    /// Name of data type family (example: FixedString, Array).
    virtual const char * getFamilyName() const = 0;

    /// Data type id. It's used for runtime type checks.
    virtual TypeIndex getTypeId() const = 0;
    /// Storage type (e.g. Int64 for Interval)
    virtual TypeIndex getColumnType() const { return getTypeId(); }

    void updateHash(SipHash & hash) const;
    virtual void updateHashImpl(SipHash & hash) const = 0;

    bool hasSubcolumn(std::string_view subcolumn_name) const;

    DataTypePtr tryGetSubcolumnType(std::string_view subcolumn_name) const;
    DataTypePtr getSubcolumnType(std::string_view subcolumn_name) const;

    /// The same, resolved against the given serialization of this type instead of the default one.
    DataTypePtr tryGetSubcolumnType(std::string_view subcolumn_name, const SerializationPtr & serialization) const;

    ColumnPtr tryGetSubcolumn(std::string_view subcolumn_name, const ColumnPtr & column) const;

    /// `initial_array_level` is the number of `Array` wrappers above this type in the column the name was resolved
    /// against, which is what `sizeN` counts from.
    ColumnPtr getSubcolumn(std::string_view subcolumn_name, const ColumnPtr & column, size_t initial_array_level = 0) const;
    SerializationPtr getSubcolumnSerialization(
        std::string_view subcolumn_name, const SerializationPtr & serialization, size_t initial_array_level = 0) const;

    using SubstreamData = SerializationSubstreamData;
    using SubstreamPath = SerializationSubstreamPath;

    /// A resolved subcolumn: everything needed to read it, plus the path saying which substream it is.
    /// The name alone does not, because subcolumn names are flat and several substreams can claim one -
    /// ``Tuple(`a.size` UInt64, `a` String)`` exposes `a.size` twice. Subcolumns resolved from the data
    /// rather than from the static enumeration get a synthesized path that identifies them the same way.
    struct SubcolumnInfo
    {
        SubstreamData data;
        SubstreamPath substreams_path;
    };

    std::optional<SubcolumnInfo> tryGetSubcolumnInfo(std::string_view subcolumn_name) const;
    /// Resolved against the given serialization of this type.
    std::optional<SubcolumnInfo> tryGetSubcolumnInfo(std::string_view subcolumn_name, const SerializationPtr & serialization) const;

    using SubcolumnCallback = std::function<void(
        const SubstreamPath &,
        const String &,
        const SubstreamData &)>;

    /// Emits every subcolumn the type exposes, one entry per name. Which substream a name resolves to
    /// is decided the same way as in getSubcolumnInfo, so a listing cannot contradict a read.
    static void forEachSubcolumn(
        const SubcolumnCallback & callback,
        const SubstreamData & data,
        size_t initial_array_level = 0);

    /// Names of the subcolumns the type declares but resolves dynamically, which the stream enumeration does not
    /// emit: the typed paths of JSON and the subcolumns under them. forEachSubcolumn asks every type it reaches,
    /// at that type's array level, resolves each name as a query does and lists it with the static ones. A type
    /// whose nested type is not a named subcolumn, Array or Nullable, delegates to it.
    using SubcolumnNameCallback = std::function<void(const String &)>;
    virtual void forEachKnownDynamicSubcolumnName(const SubcolumnNameCallback &, size_t /*array_level*/) const {}

    /// The number of types nested directly in this one. Zero for a type that has none.
    virtual size_t getNumberOfChildren() const { return 0; }

    /// The `index`-th type nested directly in this one, `index < getNumberOfChildren()`, in a canonical
    /// order that `cloneWithChildren` accepts back.
    /// The order is part of the contract - a walker may zip the children of two types of the same kind
    /// positionally - so an implementation must never derive it from the iteration order of a hash
    /// table. It returns a reference to a member the type already holds, so enumerating the children
    /// allocates nothing and touches no reference count: the walks in `DataTypes/TypeTree.h` run once
    /// per block header and per query-analysis check, and are written on top of these two methods.
    virtual const DataTypePtr & getChild(size_t index) const;

    /// All the children in one container, for a caller that needs them as a whole. This allocates, so
    /// a walk over the tree should enumerate them with `getNumberOfChildren` and `getChild` instead.
    DataTypes getChildren() const;

    /// Rebuild this type with `new_children`, given in the same order and number as `getChild`,
    /// in place of its current children. Everything about the type that is not a child is kept:
    /// `Tuple` element names and explicit-name mode, `Variant` discriminator order, `Object` path names
    /// and limits.
    /// The result carries no customization even when this type has one, because a custom name is not
    /// generally still correct for different children; re-deriving it is the caller's decision, see
    /// `IDataTypeCustomName::rederiveFor` and `CustomizationPolicy` in `DataTypes/TypeTree.h`.
    DataTypePtr cloneWithChildren(const DataTypes & new_children) const;

    Names getSubcolumnNames() const;

    virtual MutableSerializationInfoPtr createSerializationInfo(const SerializationInfoSettings & settings) const;
    virtual SerializationInfoPtr getSerializationInfo(const IColumn & column, const SerializationInfoSettings & settings) const;
    /// Convenience overload that enables all supported serializations. Callers that do not care about
    /// the serialization versions (most of them) use this one; only the Native writer/reader pass
    /// explicit settings to pick the protocol-version-dependent variants.
    SerializationInfoPtr getSerializationInfo(const IColumn & column) const;

    /// TODO: support more types.
    virtual bool supportsSparseSerialization() const { return !haveSubtypes(); }

    virtual bool canBeInsideSparseColumns() const { return supportsSparseSerialization(); }

    SerializationPtr getDefaultSerialization() const;

    /// Chooses serialization according to collected information about content of column.
    virtual SerializationPtr getSerialization(const SerializationInfo & info) const;

    SerializationPtr getSerialization(const SerializationInfoSettings & settings) const;

    SerializationPtr wrapSerializationBasedOnKindStack(SerializationPtr serialization, const SerializationKindStack & kind_stack, const SerializationInfoSettings & settings) const;

    /// Chooses between subcolumn serialization and regular serialization according to @column.
    /// This method typically should be used to get serialization for reading column or subcolumn.
    static SerializationPtr getSerialization(const NameAndTypePair & column, const SerializationInfo & info);

    static SerializationPtr getSerialization(const NameAndTypePair & column, const SerializationInfoSettings & settings);

    static SerializationPtr getSerialization(const NameAndTypePair & column);

protected:
    virtual String doGetName() const { return getFamilyName(); }
    virtual DataTypePtr doCloneWithChildren(const DataTypes & new_children) const;
    virtual SerializationPtr doGetSerialization(const SerializationInfoSettings & settings) const = 0;

    virtual String doGetPrettyName(size_t /*indent*/) const { return doGetName(); }

public:
    /** Create empty column for corresponding type and default serialization.
      */
    virtual MutableColumnPtr createColumn() const = 0;

    /** Creates a column with specified size, without initializing values.
      * This is useful when you need to create a large column to fill later (e.g. the result of a function)
      * Default implementation uses createColumn and cloneResized.
      */
    virtual MutableColumnPtr createUninitializedColumnWithSize(size_t size) const;

    /** Create empty column for corresponding type and serialization.
     */
    MutableColumnPtr createColumn(const ISerialization & serialization) const;

    /** Create ColumnConst for corresponding type, with specified size and value.
      */
    virtual MutableColumnConstPtr createColumnConst(size_t size, const Field & field) const;
    MutableColumnConstPtr createColumnConstWithDefaultValue(size_t size) const;

    /** Get default value of data type.
      * It is the "default" default, regardless the fact that a table could contain different user-specified default.
      */
    virtual Field getDefault() const = 0;

    /** The data type can be promoted in order to try to avoid overflows.
      * Data types which can be promoted are typically Number or Decimal data types.
      */
    virtual bool canBePromoted() const { return false; }

    /** Return the promoted numeric data type of the current data type. Throw an exception if `canBePromoted() == false`.
      */
    virtual DataTypePtr promoteNumericType() const;

    /** Directly insert default value into a column. Default implementation use method IColumn::insertDefault.
      * This should be overridden if data type default value differs from column default value (example: Enum data types).
      */
    virtual void insertDefaultInto(IColumn & column) const;

    void insertManyDefaultsInto(IColumn & column, size_t n) const;

    /// Returns true if insertDefaultInto simply calls column.insertDefault()
    /// without any type-specific logic (e.g., Enum inserts first enum value instead of zero).
    virtual bool isDefaultInsertTrivial() const { return true; }

    /// Checks that two instances belong to the same type
    virtual bool equals(const IDataType & rhs) const = 0;

    /// Various properties on behaviour of data type.

    /** The data type is dependent on parameters and types with different parameters are different.
      * Examples: FixedString(N), Tuple(T1, T2), Nullable(T).
      * Otherwise all instances of the same class are the same types.
      */
    virtual bool isParametric() const = 0;

    /** The data type is dependent on parameters and at least one of them is another type.
      * Examples: Tuple(T1, T2), Nullable(T). But FixedString(N) is not.
      */
    virtual bool haveSubtypes() const = 0;

    /** Can appear in table definition.
      * Counterexamples: Interval, Nothing.
      */
    virtual bool cannotBeStoredInTables() const { return false; }

    /** In text formats that render "pretty" tables,
      *  is it better to align value right in table cell.
      * Examples: numbers, even nullable.
      */
    virtual bool shouldAlignRightInPrettyFormats() const { return false; }

    /** Does formatted value in any text format can contain anything but valid UTF8 sequences.
      * Example: String (because it can contain arbitrary bytes).
      * Counterexamples: numbers, Date, DateTime.
      * For Enum, it depends.
      */
    virtual bool textCanContainOnlyValidUTF8() const { return false; }

    /** Is it possible to compare for less/greater, to calculate min/max?
      * Not necessarily totally comparable. For example, floats are comparable despite the fact that NaNs compares to nothing.
      * The same for nullable of comparable types: they are comparable (but not totally-comparable).
      */
    virtual bool isComparable() const { return false; }

    /// Is it possible to compare for equal?
    virtual bool isComparableForEquality() const { return isComparable(); }

    /** Does it make sense to use this type with COLLATE modifier in ORDER BY.
      * Example: String, but not FixedString.
      */
    virtual bool canBeComparedWithCollation() const { return false; }

    /** If the type is totally comparable (Ints, Date, DateTime, DateTime64, not nullable, not floats)
      *  and "simple" enough (not String, FixedString) to be used as version number
      *  (to select rows with maximum version).
      */
    virtual bool canBeUsedAsVersion() const { return false; }

    /** Values of data type can be summed (possibly with overflow, within the same data type).
      * Example: numbers, even nullable. Not Date/DateTime. Not Enum.
      * Enums can be passed to aggregate function 'sum', but the result is Int64, not Enum, so they are not summable.
      */
    virtual bool isSummable() const { return false; }

    /** Can be used in operations like bit and, bit shift, bit not, etc.
      */
    virtual bool canBeUsedInBitOperations() const { return false; }

    /** Can be used in boolean context (WHERE, HAVING).
      * UInt8, maybe nullable.
      */
    virtual bool canBeUsedInBooleanContext() const { return false; }

    /** Numbers, Enums, Date, DateTime. Not nullable.
      */
    virtual bool isValueRepresentedByNumber() const { return false; }

    /** Integers, Enums, Date, DateTime. Not nullable.
      */
    virtual bool isValueRepresentedByInteger() const { return false; }

    /** Unsigned Integers, Date, DateTime. Not nullable.
      */
    virtual bool isValueRepresentedByUnsignedInteger() const { return false; }

    /** Values are unambiguously identified by contents of contiguous memory region,
      *  that can be obtained by IColumn::getDataAt method.
      * Examples: numbers, Date, DateTime, String, FixedString,
      *  and Arrays of numbers, Date, DateTime, FixedString, Enum, but not String.
      *  (because Array(String) values became ambiguous if you concatenate Strings).
      * Counterexamples: Nullable, Tuple.
      */
    virtual bool isValueUnambiguouslyRepresentedInContiguousMemoryRegion() const { return false; }

    virtual bool isValueUnambiguouslyRepresentedInFixedSizeContiguousMemoryRegion() const
    {
        return isValueRepresentedByNumber();
    }

    /** Example: numbers, Date, DateTime, FixedString, Enum... Nullable and Tuple of such types.
      * Counterexamples: String, Array.
      * It's Ok to return false for AggregateFunction despite the fact that some of them have fixed size state.
      */
    virtual bool haveMaximumSizeOfValue() const { return false; }

    /** Size in amount of bytes in memory. Throws an exception if not haveMaximumSizeOfValue.
      */
    virtual size_t getMaximumSizeOfValueInMemory() const { return getSizeOfValueInMemory(); }

    /** Throws an exception if value is not of fixed size.
      */
    virtual size_t getSizeOfValueInMemory() const;

    /** Integers (not floats), Enum, String, FixedString.
      */
    virtual bool isCategorial() const { return false; }

    virtual bool isNullable() const { return false; }

    /** Is this type can represent only NULL value? (It also implies isNullable)
      */
    virtual bool onlyNull() const { return false; }

    /** If this data type cannot be wrapped in Nullable data type.
      */
    virtual bool canBeInsideNullable() const { return false; }

    virtual bool lowCardinality() const { return false; }

    /// Checks if this type is LowCardinality(Nullable(...))
    virtual bool isLowCardinalityNullable() const { return false; }

    /// Strings, Numbers, Date, DateTime, Nullable
    virtual bool canBeInsideLowCardinality() const { return false; }

    /// Checks if column has dynamic subcolumns.
    virtual bool hasDynamicSubcolumns() const;
    /// Checks if column can create dynamic subcolumns data and getDynamicSubcolumnInfo can be called.
    virtual bool hasDynamicSubcolumnsData() const { return false; }

    /// Whether the type would resolve this name from the data as a dynamic subcolumn, answered without building anything.
    virtual bool canResolveDynamicSubcolumn(std::string_view /*subcolumn_name*/) const { return false; }

    /// Resolves a subcolumn the data provides rather than the type, e.g. a path of a JSON column.
    virtual std::unique_ptr<SubcolumnInfo> getDynamicSubcolumnInfo(
        std::string_view subcolumn_name,
        const SubstreamData & data,
        size_t initial_array_level,
        bool throw_if_null) const;

    /// Resolves only the names forEachKnownDynamicSubcolumnName offers, nullptr for any other name.
    virtual std::unique_ptr<SubcolumnInfo> getKnownDynamicSubcolumnInfo(
        std::string_view /*subcolumn_name*/, const SubstreamData & /*data*/, size_t /*initial_array_level*/) const
    {
        return nullptr;
    }

    /// Checks if this type or any nested type has dynamic internal structure (like JSON or Dynamic).
    virtual bool hasDynamicStructure() const { return false; }

    /// Updates avg_value_size_hint for newly read column. Uses to optimize deserialization. Zero expected for first column.
    static void updateAvgValueSizeHint(const IColumn & column, double & avg_value_size_hint);

protected:
    friend class DataTypeFactory;
    friend class AggregateFunctionSimpleState;

    /// This is mutable to allow setting custom name and serialization on `const IDataType` post construction.
    mutable DataTypeCustomNamePtr custom_name;
    mutable SerializationPtr custom_serialization;

public:
    /// Customize this DataType
    void setCustomization(DataTypeCustomDescPtr custom_desc_) const;

    bool hasCustomName() const { return static_cast<bool>(custom_name.get()); }
    const IDataTypeCustomName * getCustomName() const { return custom_name.get(); }
    const ISerialization * getCustomSerialization() const { return custom_serialization.get(); }

protected:
    /// With `allow_dynamic_subcolumns` false, only the subcolumns the type knows are resolved, none from the data.
    static std::unique_ptr<SubcolumnInfo> getSubcolumnInfo(
        std::string_view subcolumn_name,
        const SubstreamData & data,
        size_t initial_array_level,
        bool throw_if_null,
        bool allow_dynamic_subcolumns = true);

private:
    /// Intrusive reference count of `DataTypePtr`.
    mutable std::atomic<UInt32> ref_counter{0};

    friend void intrusive_ptr_add_ref(const IDataType * p) noexcept;
    friend void intrusive_ptr_release(const IDataType * p) noexcept;
};


/// Some sugar to check data type of IDataType
struct WhichDataType
{
    TypeIndex idx;

    constexpr WhichDataType(TypeIndex idx_ = TypeIndex::Nothing) : idx(idx_) {} /// NOLINT
    constexpr WhichDataType(const IDataType & data_type) : idx(data_type.getTypeId()) {} /// NOLINT
    constexpr WhichDataType(const IDataType * data_type) : idx(data_type->getTypeId()) {} /// NOLINT

    // `shared_ptr::operator->` is not constexpr
    WhichDataType(const DataTypePtr & data_type) : idx(data_type->getTypeId()) {} /// NOLINT

    [[nodiscard]] constexpr bool isUInt8() const { return idx == TypeIndex::UInt8; }
    [[nodiscard]] constexpr bool isUInt16() const { return idx == TypeIndex::UInt16; }
    [[nodiscard]] constexpr bool isUInt32() const { return idx == TypeIndex::UInt32; }
    [[nodiscard]] constexpr bool isUInt64() const { return idx == TypeIndex::UInt64; }
    [[nodiscard]] constexpr bool isUInt128() const { return idx == TypeIndex::UInt128; }
    [[nodiscard]] constexpr bool isUInt256() const { return idx == TypeIndex::UInt256; }
    [[nodiscard]] constexpr bool isUInt512() const { return idx == TypeIndex::UInt512; }
    [[nodiscard]] constexpr bool isNativeUInt() const { return isUInt8() || isUInt16() || isUInt32() || isUInt64(); }
    [[nodiscard]] constexpr bool isUInt() const { return isNativeUInt() || isUInt128() || isUInt256() || isUInt512(); }

    [[nodiscard]] constexpr bool isInt8() const { return idx == TypeIndex::Int8; }
    [[nodiscard]] constexpr bool isInt16() const { return idx == TypeIndex::Int16; }
    [[nodiscard]] constexpr bool isInt32() const { return idx == TypeIndex::Int32; }
    [[nodiscard]] constexpr bool isInt64() const { return idx == TypeIndex::Int64; }
    [[nodiscard]] constexpr bool isInt128() const { return idx == TypeIndex::Int128; }
    [[nodiscard]] constexpr bool isInt256() const { return idx == TypeIndex::Int256; }
    [[nodiscard]] constexpr bool isInt512() const { return idx == TypeIndex::Int512; }
    [[nodiscard]] constexpr bool isNativeInt() const { return isInt8() || isInt16() || isInt32() || isInt64(); }
    [[nodiscard]] constexpr bool isInt() const { return isNativeInt() || isInt128() || isInt256() || isInt512(); }

    [[nodiscard]] constexpr bool isNativeInteger() const { return isNativeInt() || isNativeUInt(); }
    [[nodiscard]] constexpr bool isInteger() const { return isInt() || isUInt(); }

    [[nodiscard]] constexpr bool isDecimal32() const { return idx == TypeIndex::Decimal32; }
    [[nodiscard]] constexpr bool isDecimal64() const { return idx == TypeIndex::Decimal64; }
    [[nodiscard]] constexpr bool isDecimal128() const { return idx == TypeIndex::Decimal128; }
    [[nodiscard]] constexpr bool isDecimal256() const { return idx == TypeIndex::Decimal256; }
    [[nodiscard]] constexpr bool isDecimal512() const { return idx == TypeIndex::Decimal512; }
    [[nodiscard]] constexpr bool isDecimal() const { return isDecimal32() || isDecimal64() || isDecimal128() || isDecimal256() || isDecimal512(); }

    [[nodiscard]] constexpr bool isBFloat16() const { return idx == TypeIndex::BFloat16; }
    [[nodiscard]] constexpr bool isFloat32() const { return idx == TypeIndex::Float32; }
    [[nodiscard]] constexpr bool isFloat64() const { return idx == TypeIndex::Float64; }
    [[nodiscard]] constexpr bool isNativeFloat() const { return isFloat32() || isFloat64(); }
    [[nodiscard]] constexpr bool isFloat() const { return isNativeFloat() || isBFloat16(); }

    [[nodiscard]] constexpr bool isIntegerOrDecimal() const { return isInteger() || isDecimal(); }
    [[nodiscard]] constexpr bool isNativeNumber() const { return isNativeInteger() || isNativeFloat(); }
    [[nodiscard]] constexpr bool isNumber() const { return isInteger() || isFloat() || isDecimal(); }

    [[nodiscard]] constexpr bool isEnum8() const { return idx == TypeIndex::Enum8; }
    [[nodiscard]] constexpr bool isEnum16() const { return idx == TypeIndex::Enum16; }
    [[nodiscard]] constexpr bool isEnum() const { return isEnum8() || isEnum16(); }

    [[nodiscard]] constexpr bool isDate() const { return idx == TypeIndex::Date; }
    [[nodiscard]] constexpr bool isDate32() const { return idx == TypeIndex::Date32; }
    [[nodiscard]] constexpr bool isDateOrDate32() const { return isDate() || isDate32(); }
    [[nodiscard]] constexpr bool isDateTime() const { return idx == TypeIndex::DateTime; }
    [[nodiscard]] constexpr bool isDateTime64() const { return idx == TypeIndex::DateTime64; }
    [[nodiscard]] constexpr bool isDateTimeOrDateTime64() const { return isDateTime() || isDateTime64(); }
    [[nodiscard]] constexpr bool isDateOrDate32OrDateTimeOrDateTime64() const { return isDateOrDate32() || isDateTimeOrDateTime64(); }
    [[nodiscard]] constexpr bool isTime() const { return idx == TypeIndex::Time; }
    [[nodiscard]] constexpr bool isTime64() const { return idx == TypeIndex::Time64; }
    [[nodiscard]] constexpr bool isTimeOrTime64() const { return isTime() || isTime64(); }
    [[nodiscard]] constexpr bool isDateOrDate32OrTimeOrTime64OrDateTimeOrDateTime64() const { return isDateOrDate32() || isTimeOrTime64() || isDateTimeOrDateTime64(); }

    [[nodiscard]] constexpr bool isString() const { return idx == TypeIndex::String; }
    [[nodiscard]] constexpr bool isFixedString() const { return idx == TypeIndex::FixedString; }
    [[nodiscard]] constexpr bool isStringOrFixedString() const { return isString() || isFixedString(); }

    [[nodiscard]] constexpr bool isUUID() const { return idx == TypeIndex::UUID; }
    [[nodiscard]] constexpr bool isIPv4() const { return idx == TypeIndex::IPv4; }
    [[nodiscard]] constexpr bool isIPv6() const { return idx == TypeIndex::IPv6; }
    [[nodiscard]] constexpr bool isArray() const { return idx == TypeIndex::Array; }
    [[nodiscard]] constexpr bool isTuple() const { return idx == TypeIndex::Tuple; }
    [[nodiscard]] constexpr bool isQBit() const { return idx == TypeIndex::QBit; }
    [[nodiscard]] constexpr bool isMap() const {return idx == TypeIndex::Map; }
    [[nodiscard]] constexpr bool isSet() const { return idx == TypeIndex::Set; }
    [[nodiscard]] constexpr bool isInterval() const { return idx == TypeIndex::Interval; }

    [[nodiscard]] constexpr bool isNothing() const { return idx == TypeIndex::Nothing; }
    [[nodiscard]] constexpr bool isNullable() const { return idx == TypeIndex::Nullable; }
    [[nodiscard]] constexpr bool isFunction() const { return idx == TypeIndex::Function; }
    [[nodiscard]] constexpr bool isAggregateFunction() const { return idx == TypeIndex::AggregateFunction; }
    [[nodiscard]] constexpr bool isSimple() const  { return isInt() || isUInt() || isFloat() || isString(); }

    [[nodiscard]] constexpr bool isLowCardinality() const { return idx == TypeIndex::LowCardinality; }

    [[nodiscard]] constexpr bool isVariant() const { return idx == TypeIndex::Variant; }
    [[nodiscard]] constexpr bool isDynamic() const { return idx == TypeIndex::Dynamic; }
    [[nodiscard]] constexpr bool isObject() const { return idx == TypeIndex::Object; }
};

/// IDataType helpers (alternative for IDataType virtual methods with single point of truth)

#define FOR_TYPES_OF_TYPE(M) \
    M(TypeIndex) \
    M(const IDataType &) \
    M(const DataTypePtr &) \
    M(WhichDataType)

#define DISPATCH(TYPE) \
bool isUInt8(TYPE data_type); \
bool isUInt16(TYPE data_type); \
bool isUInt32(TYPE data_type); \
bool isUInt64(TYPE data_type);\
bool isUInt128(TYPE data_type);\
bool isUInt256(TYPE data_type); \
bool isUInt512(TYPE data_type); \
bool isNativeUInt(TYPE data_type); \
bool isUInt(TYPE data_type); \
\
bool isInt8(TYPE data_type); \
bool isInt16(TYPE data_type); \
bool isInt32(TYPE data_type); \
bool isInt64(TYPE data_type); \
bool isInt128(TYPE data_type); \
bool isInt256(TYPE data_type); \
bool isInt512(TYPE data_type); \
bool isNativeInt(TYPE data_type); \
bool isInt(TYPE data_type); \
\
bool isInteger(TYPE data_type); \
bool isNativeInteger(TYPE data_type); \
\
bool isDecimal(TYPE data_type); \
bool isDecimal64(TYPE data_type); \
\
bool isFloat(TYPE data_type); \
bool isNativeFloat(TYPE data_type); \
\
bool isIntegerOrDecimal(TYPE data_type); \
bool isNativeNumber(TYPE data_type); \
bool isNumber(TYPE data_type); \
\
bool isEnum8(TYPE data_type); \
bool isEnum16(TYPE data_type); \
bool isEnum(TYPE data_type); \
\
bool isDate(TYPE data_type); \
bool isDate32(TYPE data_type); \
bool isDateOrDate32(TYPE data_type); \
bool isDateTime(TYPE data_type); \
bool isDateTime64(TYPE data_type); \
bool isDateTimeOrDateTime64(TYPE data_type); \
bool isDateOrDate32OrDateTimeOrDateTime64(TYPE data_type); \
bool isTime(TYPE data_type); \
bool isTime64(TYPE data_type); \
bool isTimeOrTime64(TYPE data_type); \
bool isDateOrDate32OrTimeOrTime64OrDateTimeOrDateTime64(TYPE data_type); \
\
bool isString(TYPE data_type); \
bool isFixedString(TYPE data_type); \
bool isStringOrFixedString(TYPE data_type); \
\
bool isUUID(TYPE data_type); \
bool isIPv4(TYPE data_type); \
bool isIPv6(TYPE data_type); \
bool isArray(TYPE data_type); \
bool isTuple(TYPE data_type); \
bool isQBit(TYPE data_type); \
bool isMap(TYPE data_type); \
bool isInterval(TYPE data_type); \
bool isVariant(TYPE data_type); \
bool isDynamic(TYPE data_type); \
bool isObject(TYPE data_type); \
bool isNothing(TYPE data_type); \
\
bool isColumnedAsNumber(TYPE data_type); \
\
bool isColumnedAsDecimal(TYPE data_type); \
\
bool isNotCreatable(TYPE data_type); \
\
bool isNotDecimalButComparableToDecimal(TYPE data_type); \

FOR_TYPES_OF_TYPE(DISPATCH)

#undef DISPATCH
#undef FOR_TYPES_OF_TYPE

/// Whether the two types are `equals`-equal and agree on the time zone a date or time function
/// reads from its argument, at every temporal position and at any depth. A zone this walk cannot
/// reach, inside a declared name or inside a type that does not expose its nested types as children,
/// is compared as part of the declared name of the position holding it.
bool haveSameExpressionIdentity(const IDataType & lhs, const IDataType & rhs);

/// Appends the time zones the predicate above compares beyond `equals`. A type that carries no zone,
/// reachable or not, keeps the digest its caller has already produced.
void updateExpressionIdentityHash(const IDataType & type, SipHash & hash);

/// Whether a value of the type holds a type of its own at any depth: the type a `Dynamic` value holds,
/// the member a `Variant` value is, the paths of a `JSON` value. `Field` and `updateHashFast` can lose it.
bool holdsATypeOfItsOwn(const IDataType & type);

/// Whether the first rows hold the same value stored the same way. For such a type a function can see how a
/// value is stored (`JSONDynamicPaths`), which `Field`, `compareAt` and `updateHashWithValue` leave out.
bool haveSameStoredValue(const IDataType & lhs_type, const IColumn & lhs, const IDataType & rhs_type, const IColumn & rhs);

/// A hash of what `haveSameStoredValue` compares.
void updateStoredValueHash(const IDataType & type, const IColumn & column, SipHash & hash);

// Same as isColumnedAsDecimal but also checks value type of underlyig column.
template <typename T, typename DataType>
inline bool isColumnedAsDecimalT(const DataType & data_type)
{
    const WhichDataType which(data_type);
    return (which.isDecimal() || which.isDateTime64() || which.isTime64()) && which.idx == TypeToTypeIndex<T>;
}

inline bool isBool(const DataTypePtr & data_type)
{
    return data_type->getName() == "Bool";
}

inline bool isNullableOrLowCardinalityNullable(const DataTypePtr & data_type)
{
    return data_type->isNullable() || data_type->isLowCardinalityNullable();
}

/// Whether two types are the same, unlike `equals`, which ignores custom names (`Bool`, `SimpleAggregateFunction`) and where
/// `Nullable` is inside an aggregate function state. A type is parsed back from its name, so equal names are the same type.
inline bool isSameType(const IDataType & lhs, const IDataType & rhs)
{
    return lhs.getName() == rhs.getName();
}

/// A type that holds no value other than NULL. onlyNull() alone is not enough:
/// it is true for Nullable(Nothing) but false for bare Nothing.
inline bool isNothingOrNullableNothing(const DataTypePtr & data_type)
{
    return isNothing(data_type) || data_type->onlyNull();
}

template <typename DataType> constexpr bool IsDataTypeDecimal = false;
template <typename DataType> constexpr bool IsDataTypeNumber = false;
template <typename DataType> constexpr bool IsDataTypeDateOrDateTime = false;
template <typename DataType> constexpr bool IsDataTypeDateOrDateTimeOrTime = false;
template <typename DataType> constexpr bool IsDataTypeDate = false;
template <typename DataType> constexpr bool IsDataTypeEnum = false;
template <typename DataType> constexpr bool IsDataTypeStringOrFixedString = false;

template <typename DataType> constexpr bool IsDataTypeDecimalOrNumber = IsDataTypeDecimal<DataType> || IsDataTypeNumber<DataType>;

template <is_decimal T>
class DataTypeDecimal;

template <typename T>
class DataTypeNumber;

class DataTypeDate;
class DataTypeDate32;
class DataTypeDateTime;
class DataTypeDateTime64;
class DataTypeTime;
class DataTypeTime64;
class DataTypeString;
class DataTypeFixedString;

template <is_decimal T> constexpr bool IsDataTypeDecimal<DataTypeDecimal<T>> = true;

/// TODO: this is garbage, remove it.
template <> inline constexpr bool IsDataTypeDecimal<DataTypeDateTime64> = true;
template <> inline constexpr bool IsDataTypeDecimal<DataTypeTime64> = true;

template <typename T> constexpr bool IsDataTypeNumber<DataTypeNumber<T>> = true;

template <> inline constexpr bool IsDataTypeDate<DataTypeDate> = true;
template <> inline constexpr bool IsDataTypeDate<DataTypeDate32> = true;

template <> inline constexpr bool IsDataTypeDateOrDateTime<DataTypeDate> = true;
template <> inline constexpr bool IsDataTypeDateOrDateTime<DataTypeDate32> = true;
template <> inline constexpr bool IsDataTypeDateOrDateTime<DataTypeDateTime> = true;
template <> inline constexpr bool IsDataTypeDateOrDateTime<DataTypeDateTime64> = true;

template <> inline constexpr bool IsDataTypeDateOrDateTimeOrTime<DataTypeDate> = true;
template <> inline constexpr bool IsDataTypeDateOrDateTimeOrTime<DataTypeDate32> = true;
template <> inline constexpr bool IsDataTypeDateOrDateTimeOrTime<DataTypeDateTime> = true;
template <> inline constexpr bool IsDataTypeDateOrDateTimeOrTime<DataTypeDateTime64> = true;
template <> inline constexpr bool IsDataTypeDateOrDateTimeOrTime<DataTypeTime> = true;
template <> inline constexpr bool IsDataTypeDateOrDateTimeOrTime<DataTypeTime64> = true;

template <> inline constexpr bool IsDataTypeStringOrFixedString<DataTypeString> = true;
template <> inline constexpr bool IsDataTypeStringOrFixedString<DataTypeFixedString> = true;

template <typename T>
class DataTypeEnum;

template <typename T> inline constexpr bool IsDataTypeEnum<DataTypeEnum<T>> = true;

#define FOR_BASIC_NUMERIC_TYPES(M) \
    M(UInt8) \
    M(UInt16) \
    M(UInt32) \
    M(UInt64) \
    M(Int8) \
    M(Int16) \
    M(Int32) \
    M(Int64) \
    M(Float32) \
    M(Float64)

#define FOR_NUMERIC_TYPES(M) \
    M(UInt8) \
    M(UInt16) \
    M(UInt32) \
    M(UInt64) \
    M(UInt128) \
    M(UInt256) \
    M(UInt512) \
    M(Int8) \
    M(Int16) \
    M(Int32) \
    M(Int64) \
    M(Int128) \
    M(Int256) \
    M(Int512) \
    M(BFloat16) \
    M(Float32) \
    M(Float64)
}

/// See https://fmt.dev/latest/api.html#formatting-user-defined-types
template <>
struct fmt::formatter<DB::DataTypePtr>
{
    constexpr static auto parse(format_parse_context & ctx)
    {
        const auto * it = ctx.begin();
        const auto * end = ctx.end();

        /// Only support {}.
        if (it != end && *it != '}')
            throw fmt::format_error("invalid format");

        return it;
    }

    template <typename FormatContext>
    auto format(const DB::DataTypePtr & type, FormatContext & ctx) const
    {
        return fmt::format_to(ctx.out(), "{}", type->getName());
    }
};
