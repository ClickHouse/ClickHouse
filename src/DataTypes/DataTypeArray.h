#pragma once

#include <DataTypes/IDataType.h>
#include <Columns/ColumnArray.h>


namespace DB
{


class DataTypeArray final : public IDataType
{
private:
    /// The type of array elements.
    DataTypePtr nested;

public:
    using FieldType = Array;
    using ColumnType = ColumnArray;
    static constexpr bool is_parametric = true;

    explicit DataTypeArray(const DataTypePtr & nested_);

    TypeIndex getTypeId() const override { return TypeIndex::Array; }

    std::string doGetName() const override
    {
        return "Array(" + nested->getName() + ")";
    }

    std::string doGetPrettyName(size_t indent) const override;

    const char * getFamilyName() const override
    {
        return "Array";
    }

    /// An experiment, not for merge: allow `Nullable(Array(T))` everywhere, to see what it changes for existing queries
    /// and tables. See https://github.com/ClickHouse/ClickHouse/issues/115394.
    bool canBeInsideNullable() const override
    {
        return true;
    }

    MutableColumnPtr createColumn() const override;

    size_t getNumberOfChildren() const override { return 1; }
    const DataTypePtr & getChild(size_t index) const override
    {
        chassert(index == 0);
        return nested;
    }

    Field getDefault() const override;

    DataTypePtr getNormalizedType() const override { return make_intrusive<DataTypeArray>(nested->getNormalizedType()); }
    bool equals(const IDataType & rhs) const override;
    bool isParametric() const override { return true; }
    bool haveSubtypes() const override { return true; }
    bool cannotBeStoredInTables() const override { return nested->cannotBeStoredInTables(); }
    bool textCanContainOnlyValidUTF8() const override { return nested->textCanContainOnlyValidUTF8(); }
    bool isComparable() const override { return nested->isComparable(); }
    bool canBeComparedWithCollation() const override { return nested->canBeComparedWithCollation(); }

    /// Array column doesn't have subcolumns by itself but allows to read subcolumns of nested column.
    /// If nested column has dynamic subcolumns, Array of this type should also be able to read these dynamic subcolumns.
    bool hasDynamicSubcolumnsData() const override { return nested->hasDynamicSubcolumnsData(); }
    bool hasDynamicStructure() const override { return nested->hasDynamicStructure(); }
    std::unique_ptr<SubcolumnInfo> getDynamicSubcolumnInfo(std::string_view subcolumn_name, const SubstreamData & data, size_t initial_array_level, bool throw_if_null) const override;
    std::unique_ptr<SubcolumnInfo> getKnownDynamicSubcolumnInfo(std::string_view subcolumn_name, const SubstreamData & data, size_t initial_array_level) const override;
    bool canResolveDynamicSubcolumn(std::string_view subcolumn_name) const override { return nested->canResolveDynamicSubcolumn(subcolumn_name); }

    void forEachKnownDynamicSubcolumnName(const SubcolumnNameCallback & callback, size_t array_level) const override
    {
        nested->forEachKnownDynamicSubcolumnName(callback, array_level + 1);
    }

    bool isValueUnambiguouslyRepresentedInContiguousMemoryRegion() const override
    {
        return nested->isValueUnambiguouslyRepresentedInFixedSizeContiguousMemoryRegion();
    }

    void updateHashImpl(SipHash & hash) const override;

    SerializationPtr doGetSerialization(const SerializationInfoSettings & settings) const override;

    const DataTypePtr & getNestedType() const { return nested; }

    /// 1 for plain array, 2 for array of arrays and so on.
    size_t getNumberOfDimensions() const;

private:
    DataTypePtr doCloneWithChildren(const DataTypes & new_children) const override;
};

}
