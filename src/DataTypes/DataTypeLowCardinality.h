#pragma once

#include <DataTypes/IDataType.h>
#include <Columns/IColumnUnique.h>
#include <base/TypeLists.h>


namespace DB
{

class ColumnString;
class ColumnFixedString;
template <typename T>
class ColumnVector;

class DataTypeLowCardinality final : public IDataType
{
private:
    DataTypePtr dictionary_type;


public:
    explicit DataTypeLowCardinality(DataTypePtr dictionary_type_);

    const DataTypePtr & getDictionaryType() const { return dictionary_type; }

    String doGetName() const override
    {
        return "LowCardinality(" + dictionary_type->getName() + ")";
    }
    const char * getFamilyName() const override { return "LowCardinality"; }

    TypeIndex getTypeId() const override { return TypeIndex::LowCardinality; }

    MutableColumnPtr createColumn() const override;

    Field getDefault() const override;

    bool equals(const IDataType & rhs) const override;

    bool isParametric() const override { return true; }
    bool haveSubtypes() const override { return true; }
    bool cannotBeStoredInTables() const override { return dictionary_type->cannotBeStoredInTables(); }
    bool hasDynamicStructure() const override { return dictionary_type->hasDynamicStructure(); }
    bool shouldAlignRightInPrettyFormats() const override { return dictionary_type->shouldAlignRightInPrettyFormats(); }
    bool textCanContainOnlyValidUTF8() const override { return dictionary_type->textCanContainOnlyValidUTF8(); }
    bool isComparable() const override { return dictionary_type->isComparable(); }
    bool canBeComparedWithCollation() const override { return dictionary_type->canBeComparedWithCollation(); }
    bool canBeUsedAsVersion() const override { return dictionary_type->canBeUsedAsVersion(); }
    bool isSummable() const override { return dictionary_type->isSummable(); }
    bool canBeUsedInBitOperations() const override { return dictionary_type->canBeUsedInBitOperations(); }
    bool canBeUsedInBooleanContext() const override { return dictionary_type->canBeUsedInBooleanContext(); }
    bool isValueRepresentedByNumber() const override { return dictionary_type->isValueRepresentedByNumber(); }
    bool isValueRepresentedByInteger() const override { return dictionary_type->isValueRepresentedByInteger(); }
    bool isValueRepresentedByUnsignedInteger() const override { return dictionary_type->isValueRepresentedByUnsignedInteger(); }
    bool isValueUnambiguouslyRepresentedInContiguousMemoryRegion() const override { return true; }
    bool haveMaximumSizeOfValue() const override { return dictionary_type->haveMaximumSizeOfValue(); }
    void updateHashImpl(SipHash & hash) const override;
    size_t getMaximumSizeOfValueInMemory() const override { return dictionary_type->getMaximumSizeOfValueInMemory(); }
    size_t getSizeOfValueInMemory() const override { return dictionary_type->getSizeOfValueInMemory(); }
    bool isCategorial() const override { return false; }
    bool isNullable() const override { return false; }
    bool onlyNull() const override { return false; }
    bool lowCardinality() const override { return true; }
    bool supportsSparseSerialization() const override { return false; }
    bool isLowCardinalityNullable() const override { return dictionary_type->isNullable(); }

    static MutableColumnUniquePtr createColumnUnique(const IDataType & keys_type);
    static MutableColumnUniquePtr createColumnUnique(const IDataType & keys_type, MutableColumnPtr && keys);

    template <typename F>
    static void callOnDictionaryColumnType(TypeIndex type, F && f)
    {
        WhichDataType which(type);
        if (which.isString())
            return f(static_cast<ColumnString *>(nullptr));
        if (which.isFixedString())
            return f(static_cast<ColumnFixedString *>(nullptr));
        if (which.isDate())
            return f(static_cast<ColumnVector<UInt16> *>(nullptr));
        if (which.isDate32())
            return f(static_cast<ColumnVector<Int32> *>(nullptr));
        if (which.isDateTime())
            return f(static_cast<ColumnVector<UInt32> *>(nullptr));
        if (which.isTime())
            return f(static_cast<ColumnVector<Int32> *>(nullptr));
        if (which.isUUID())
            return f(static_cast<ColumnVector<UUID> *>(nullptr));
        if (which.isIPv4())
            return f(static_cast<ColumnVector<IPv4> *>(nullptr));
        if (which.isIPv6())
            return f(static_cast<ColumnVector<IPv6> *>(nullptr));
        if (which.isInterval())
            return f(static_cast<ColumnVector<Int64> *>(nullptr));
        if (which.isInt() || which.isUInt() || which.isFloat())
        {
            bool found = false;
            TypeListUtils::forEach(
                TypeListIntAndFloat{},
                [&]<typename T>(TypeList<T>)
                {
                    if (type == TypeToTypeIndex<T>)
                    {
                        found = true;
                        f(static_cast<ColumnVector<T> *>(nullptr));
                    }
                });
            if (found)
                return;
        }
        throwUnexpectedDictionaryType(type);
    }

    size_t getNumberOfChildren() const override { return 1; }
    const DataTypePtr & getChild(size_t index) const override
    {
        chassert(index == 0);
        return dictionary_type;
    }

private:
    [[noreturn]] static void throwUnexpectedDictionaryType(TypeIndex type);

    DataTypePtr doCloneWithChildren(const DataTypes & new_children) const override;
    SerializationPtr doGetSerialization(const SerializationInfoSettings & settings) const override;

    template <typename ... Params>
    using SerializeFunctionPtr = void (IDataType::*)(const IColumn &, size_t, Params ...) const;

    template <typename... Params, typename... Args>
    void serializeImpl(const IColumn & column, size_t row_num, SerializeFunctionPtr<Params...> func, Args &&... args) const;

    template <typename ... Params>
    using DeserializeFunctionPtr = void (IDataType::*)(IColumn &, Params ...) const;

    template <typename ... Params, typename... Args>
    void deserializeImpl(IColumn & column, DeserializeFunctionPtr<Params...> func, Args &&... args) const;

    template <typename Creator>
    static MutableColumnUniquePtr createColumnUniqueImpl(const IDataType & keys_type, const Creator & creator);
};

/// Returns dictionary type if type is DataTypeLowCardinality, type otherwise.
DataTypePtr removeLowCardinality(const DataTypePtr & type);
/// Same as above, but does not copy the shared pointer.
const IDataType & removeLowCardinality(const IDataType & type [[clang::lifetimebound]]);

/// Remove LowCardinality recursively from all nested types.
DataTypePtr recursiveRemoveLowCardinality(const DataTypePtr & type);

/// Remove LowCardinality recursively from all nested columns.
ColumnPtr recursiveRemoveLowCardinality(const ColumnPtr & column);

/// Convert column of type from_type to type to_type by converting nested LowCardinality columns.
ColumnPtr recursiveLowCardinalityTypeConversion(const ColumnPtr & column, const DataTypePtr & from_type, const DataTypePtr & to_type);

/// Removes LowCardinality and Nullable in a correct order and returns T
/// if the type is LowCardinality(T) or LowCardinality(Nullable(T)); type otherwise
DataTypePtr removeLowCardinalityAndNullable(const DataTypePtr & type);
}
