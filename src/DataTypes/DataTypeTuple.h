#pragma once

#include <DataTypes/IDataType.h>
#include <Common/VectorWithMemoryTracking.h>
#include <optional>


namespace DB
{

/** Tuple data type.
  * Used as an intermediate result when evaluating expressions.
  * Also can be used as a column - the result of the query execution.
  *
  * Tuple elements can have names.
  * If an element is unnamed, it will have automatically assigned name like '1', '2', '3' corresponding to its position.
  * Manually assigned names must not begin with digit. Names must be unique.
  *
  * All tuples with same size and types of elements are equivalent for expressions, regardless to names of elements.
  */
class DataTypeTuple final : public IDataType
{
private:
    DataTypes elems;
    Strings names;
    bool has_explicit_names;

public:
    static constexpr bool is_parametric = true;

    explicit DataTypeTuple(const DataTypes & elems);
    DataTypeTuple(const DataTypes & elems, const Strings & names);

    TypeIndex getTypeId() const override { return TypeIndex::Tuple; }
    std::string doGetName() const override;
    std::string doGetPrettyName(size_t indent) const override;
    const char * getFamilyName() const override { return "Tuple"; }

    bool canBeInsideNullable() const override { return true; }
    bool supportsSparseSerialization() const override { return true; }
    bool canBeInsideSparseColumns() const override { return false; }

    MutableColumnPtr createColumn() const override;

    Field getDefault() const override;
    void insertDefaultInto(IColumn & column) const override;
    bool isDefaultInsertTrivial() const override;
    MutableColumnConstPtr createColumnConst(size_t size, const Field & field) const override;

    bool equals(const IDataType & rhs) const override;

    bool isParametric() const override { return true; }
    bool haveSubtypes() const override { return !elems.empty(); }
    bool isComparable() const override;
    bool textCanContainOnlyValidUTF8() const override;
    bool hasDynamicStructure() const override;
    bool haveMaximumSizeOfValue() const override;
    size_t getMaximumSizeOfValueInMemory() const override;
    size_t getSizeOfValueInMemory() const override;

    SerializationPtr doGetSerialization(const SerializationInfoSettings & settings) const override;
    SerializationPtr getSerialization(const SerializationInfo & info) const override;
    MutableSerializationInfoPtr createSerializationInfo(const SerializationInfoSettings & settings) const override;
    SerializationInfoPtr getSerializationInfo(const IColumn & column, const SerializationInfoSettings & settings) const override;
    using IDataType::getSerializationInfo;

    DataTypePtr getNormalizedType() const override;
    const DataTypePtr & getElement(size_t i) const { return elems[i]; }
    const DataTypes & getElements() const { return elems; }
    const Strings & getElementNames() const { return names; }

    size_t getPositionByName(std::string_view name, bool case_insensitive = false) const;
    std::optional<size_t> tryGetPositionByName(std::string_view name, bool case_insensitive = false) const;
    String getNameByPosition(size_t i) const;

    /// The element of this tuple that each element of `to` takes, each taken at most once: the one with the same name, else, with
    /// `case_insensitive`, the only one whose name differs only by case (AMBIGUOUS_COLUMN_NAME if several do, or, given `ambiguous`,
    /// none and `*ambiguous` set), if it is not taken.
    VectorWithMemoryTracking<std::optional<size_t>> matchElementsByName(const DataTypeTuple & to, bool case_insensitive) const;
    static VectorWithMemoryTracking<std::optional<size_t>> matchElementsByName(
        const Strings & from_names, const Strings & to_names, bool case_insensitive, bool * ambiguous = nullptr);
    [[noreturn]] static void throwAmbiguousCaseInsensitiveName(std::string_view name, std::string_view first, std::string_view second);

    bool hasExplicitNames() const { return has_explicit_names; }

    /// Whether `names` can be the element names of a named `Tuple`: they must be non-empty, unique and not `null`.
    static bool hasValidElementNames(const Strings & names);

    void updateHashImpl(SipHash & hash) const override;

    size_t getNumberOfChildren() const override { return elems.size(); }
    const DataTypePtr & getChild(size_t index) const override
    {
        chassert(index < elems.size());
        return elems[index];
    }

private:
    DataTypePtr doCloneWithChildren(const DataTypes & new_children) const override;
    SerializationInfoMutablePtr getSerializationInfoImpl(const IColumn & column, const SerializationInfoSettings & settings) const;
};

/// Returns the type with explicit element names removed from all Tuples inside it (descends into
/// Tuple, Array, Map, Nullable and LowCardinality). Returns the same type object if there is
/// nothing to change. Used for implicit comparison casts (e.g. the left hand side of IN against
/// the set elements), where the elements of tuples are matched positionally regardless of names.
DataTypePtr recursiveRemoveTupleElementNames(const DataTypePtr & type);

}
