#pragma once

#include <DataTypes/IDataType.h>
#include <Columns/ColumnFixedArray.h>
#include <Common/VectorWithMemoryTracking.h>


namespace DB
{

/** `FixedArray(N, T)` - an array of exactly `N` elements of type `T`.
  *
  * A multidimensional array can be written as `FixedArray(N, M, T)`, which is the same type as `FixedArray(N, FixedArray(M, T))`.
  * The name of the type is always written in the first form.
  *
  * The values are the same as of `Array(T)`, and the functions that are not specialized for `FixedArray` process it as `Array`.
  * But the size is a part of the type, so the sizes are not stored, and the elements of a multidimensional array are stored
  * contiguously, like a tensor.
  *
  * The dimensions can have names: `FixedArray('y' = 720, 'x' = 1280, UInt8)`.
  *
  * `FixedArray(N, T, S)` is stored in a table as `N / S` groups of `S` elements, every group in its own streams, so that
  * the first elements can be read without the others. It is only about the storage: in memory, the elements are together.
  */
class DataTypeFixedArray final : public IDataType
{
private:
    size_t n;
    DataTypePtr nested;
    /// Empty if the dimension has no name.
    String dimension_name;
    /// The number of elements in a group. Zero if the array is not split.
    size_t stride;

public:
    using FieldType = Array;
    using ColumnType = ColumnFixedArray;
    static constexpr bool is_parametric = true;

    /// The limit for the total number of elements in a value, which is the product of all dimensions.
    static constexpr size_t MAX_ELEMENTS = 1ULL << 30;

    /// The limit for the number of dimensions of directly nested `FixedArray` types, as in NumPy.
    /// Without it, `FixedArray(1, 1, ..., T)` with many dimensions of size 1 is expensive to analyze.
    static constexpr size_t MAX_RANK = 64;

    /// The limit for the number of groups with their own streams.
    static constexpr size_t MAX_GROUPS = 1024;

    /// Only the outermost dimension can be split, so the nested type loses its `stride`.
    DataTypeFixedArray(size_t n_, const DataTypePtr & nested_, String dimension_name_ = {}, size_t stride_ = 0);

    TypeIndex getTypeId() const override { return TypeIndex::FixedArray; }
    std::string doGetName() const override;
    std::string doGetPrettyName(size_t indent) const override;
    const char * getFamilyName() const override { return "FixedArray"; }

    bool canBeInsideNullable() const override { return false; }

    MutableColumnPtr createColumn() const override;

    size_t getNumberOfChildren() const override { return 1; }
    const DataTypePtr & getChild(size_t index) const override
    {
        chassert(index == 0);
        return nested;
    }

    Field getDefault() const override;
    /// The elements get the defaults of the nested type, like `Enum8('a' = 1)`, whose default is not zero.
    void insertDefaultInto(IColumn & column) const override;
    bool isDefaultInsertTrivial() const override { return nested->isDefaultInsertTrivial(); }

    DataTypePtr getNormalizedType() const override { return make_intrusive<DataTypeFixedArray>(n, nested->getNormalizedType()); }
    bool equals(const IDataType & rhs) const override;
    bool isParametric() const override { return true; }
    bool haveSubtypes() const override { return true; }
    bool cannotBeStoredInTables() const override { return nested->cannotBeStoredInTables(); }
    bool textCanContainOnlyValidUTF8() const override { return nested->textCanContainOnlyValidUTF8(); }
    bool isComparable() const override { return nested->isComparable(); }
    bool canBeComparedWithCollation() const override { return nested->canBeComparedWithCollation(); }
    /// Like `Array`, the container has no subcolumns by itself, but allows to read the dynamic subcolumns of the elements.
    bool hasDynamicSubcolumnsData() const override { return nested->hasDynamicSubcolumnsData(); }
    bool hasDynamicStructure() const override { return nested->hasDynamicStructure(); }
    std::unique_ptr<SubcolumnInfo> getDynamicSubcolumnInfo(std::string_view subcolumn_name, const SubstreamData & data, size_t initial_array_level, bool throw_if_null) const override;
    std::unique_ptr<SubcolumnInfo> getKnownDynamicSubcolumnInfo(std::string_view subcolumn_name, const SubstreamData & data, size_t initial_array_level) const override;
    bool canResolveDynamicSubcolumn(std::string_view subcolumn_name) const override { return nested->canResolveDynamicSubcolumn(subcolumn_name); }
    void forEachKnownDynamicSubcolumnName(const SubcolumnNameCallback & callback, size_t array_level) const override
    {
        nested->forEachKnownDynamicSubcolumnName(callback, array_level + 1);
    }

    bool haveMaximumSizeOfValue() const override { return nested->haveMaximumSizeOfValue(); }
    size_t getMaximumSizeOfValueInMemory() const override { return n * nested->getMaximumSizeOfValueInMemory(); }
    size_t getSizeOfValueInMemory() const override { return n * nested->getSizeOfValueInMemory(); }

    /// The value is `n` consecutive values of the nested type, available with `IColumn::getDataAt`.
    bool isValueUnambiguouslyRepresentedInContiguousMemoryRegion() const override
    {
        /// A contiguous value of a nested FixedArray has the fixed size as well.
        return nested->isValueUnambiguouslyRepresentedInFixedSizeContiguousMemoryRegion()
            || (nested->getTypeId() == TypeIndex::FixedArray && nested->isValueUnambiguouslyRepresentedInContiguousMemoryRegion());
    }
    /// Not the fixed size region: the keys of such types are packed by reading the column as `ColumnFixedSizeHelper`,
    /// but the values of `ColumnFixedArray` are in its nested column.
    bool isValueUnambiguouslyRepresentedInFixedSizeContiguousMemoryRegion() const override { return false; }

    void updateHashImpl(SipHash & hash) const override;

    SerializationPtr doGetSerialization(const SerializationInfoSettings & settings) const override;

    size_t getArraySize() const { return n; }
    const DataTypePtr & getNestedType() const { return nested; }
    const String & getDimensionName() const { return dimension_name; }
    size_t getStride() const { return stride; }

    /// The name of the subcolumn with a group, whose number starts from zero: `stride1`, `stride2`, ...
    static String getGroupName(size_t group) { return "stride" + std::to_string(group + 1); }

private:
    /// `'y' = 720, 'x' = 1280`, and the type of the elements.
    std::pair<String, const IDataType *> getDimensionsAndElement() const;
    DataTypePtr doCloneWithChildren(const DataTypes & new_children) const override;
};

/// Replaces `FixedArray` with `Array` of the same elements in the type and in its nested types (inside `Array`, `Tuple`,
/// `Map` and `Nullable`). Returns the same pointer if the type does not contain `FixedArray`.
DataTypePtr recursiveRemoveFixedArray(const DataTypePtr & type);

/// The names of the directly nested dimensions, empty for the ones without a name.
VectorWithMemoryTracking<String> getDimensionNames(const DataTypePtr & type);

}
