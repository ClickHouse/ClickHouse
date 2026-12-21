#pragma once

#include <DataTypes/IDataType.h>


namespace DB
{

/** Map data type.
  * Map is implemented as two arrays of keys and values.
  * Serialization of type 'Map(K, V)' is similar to serialization.
  * of 'Array(Tuple(keys K, values V))' or in other words of 'Nested(keys K, valuev V)'.
  */
class DataTypeMap final : public IDataType
{
private:
    DataTypePtr key_type;
    DataTypePtr value_type;

    /// 'nested' is an Array(Tuple(key_type, value_type))
    DataTypePtr nested;

public:
    static constexpr bool is_parametric = true;

    /// Prefix used for dynamic subcolumn names that represent a single map key, e.g. `m.key_foo`.
    static constexpr std::string_view KEY_SUBCOLUMN_PREFIX = "key_";

    explicit DataTypeMap(const DataTypePtr & nested_);
    explicit DataTypeMap(const DataTypes & elems);
    DataTypeMap(const DataTypePtr & key_type_, const DataTypePtr & value_type_);

    TypeIndex getTypeId() const override { return TypeIndex::Map; }
    std::string doGetName() const override;
    std::string doGetPrettyName(size_t indent) const override;
    const char * getFamilyName() const override { return "Map"; }

    bool canBeInsideNullable() const override { return false; }

    MutableColumnPtr createColumn() const override;

    Field getDefault() const override;

    bool equals(const IDataType & rhs) const override;
    bool isComparable() const override { return key_type->isComparable() && value_type->isComparable(); }
    bool isParametric() const override { return true; }
    bool haveSubtypes() const override { return true; }
    DataTypePtr getNormalizedType() const override
    {
        return make_intrusive<DataTypeMap>(key_type->getNormalizedType(), value_type->getNormalizedType());
    }
    const DataTypePtr & getKeyType() const { return key_type; }
    const DataTypePtr & getValueType() const { return value_type; }

    void updateHashImpl(SipHash & hash) const override;
    DataTypes getKeyValueTypes() const { return {key_type, value_type}; }
    const DataTypePtr & getNestedType() const { return nested; }
    DataTypePtr getNestedTypeWithUnnamedTuple() const;
    DataTypePtr getNestedDataType() const;

    SerializationPtr doGetSerialization(const SerializationInfoSettings & settings) const override;

    static bool isValidKeyType(DataTypePtr key_type);
    /// Whether `map_type` is eligible for `map_normalize_keys` (top-level `Map(String, V)`).
    static bool isNormalizableMap(const DataTypeMap & map_type);
    static bool isNormalizableMapType(const IDataType & type);

    /// Fast check before part-column lookup: whether `subcolumn_name` can possibly address a `Map` key subcolumn.
    static bool mayHaveMapKeySubcolumn(const IDataType & storage_type, std::string_view subcolumn_name)
    {
        switch (storage_type.getTypeId())
        {
            case TypeIndex::Map:
                return subcolumn_name.starts_with(KEY_SUBCOLUMN_PREFIX);
            case TypeIndex::Tuple:
                return subcolumn_name.contains('.');
            case TypeIndex::Nullable:
                return !subcolumn_name.empty();
            default:
                return false;
        }
    }

    /// Whether `subcolumn_name` accesses a `Map` key subcolumn (`key_<k>`) whose enclosing `Map`
    /// type differs between `storage_type` and `part_type` (e.g. after an unfinished `ALTER MODIFY COLUMN`).
    static bool isMapKeySubcolumnWithDifferentType(
        const IDataType & storage_type,
        const IDataType & part_type,
        std::string_view subcolumn_name);

    size_t getNumberOfChildren() const override { return 2; }
    const DataTypePtr & getChild(size_t index) const override
    {
        chassert(index < 2);
        return index == 0 ? key_type : value_type;
    }

    bool hasDynamicSubcolumnsData() const override { return true; }
    bool hasDynamicStructure() const override { return key_type->hasDynamicStructure() || value_type->hasDynamicStructure(); }
    std::unique_ptr<SubcolumnInfo> getDynamicSubcolumnInfo(std::string_view subcolumn_name, const SubstreamData & data, size_t initial_array_level, bool throw_if_null) const override;
    bool canResolveDynamicSubcolumn(std::string_view subcolumn_name) const override;
private:
    DataTypePtr doCloneWithChildren(const DataTypes & new_children) const override;
    void assertKeyType() const;
    /// Parses the key of a `key_<serialized_key>` subcolumn name, null if the name is not of that form
    /// or the key does not parse as the key type.
    MutableColumnPtr tryParseSubcolumnKey(std::string_view subcolumn_name) const;
};

class Block;
class NamesAndTypesList;

/// Sorts keys ascending by raw UTF-8 bytes and drops duplicate keys (keeping first value)
/// for a top-level `Map(String, V)` column. No-op for all other column types.
ColumnPtr normalizeMapColumnKeys(const ColumnPtr & column, const IDataType & type);

/// Normalizes all physical top-level `Map(String, V)` columns (present in `physical_columns`) in `block`.
void normalizeBlockMapKeys(Block & block, const NamesAndTypesList & physical_columns);

}

