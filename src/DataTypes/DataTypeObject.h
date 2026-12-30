#pragma once

#include <Core/Field.h>
#include <DataTypes/DataTypeDynamic.h>
#include <DataTypes/IDataType.h>
#include <Common/StringHashForHeterogeneousLookup.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

namespace re2
{
class RE2;
}

namespace DB
{

class DataTypeObject final : public IDataType
{
public:
    enum class SchemaFormat
    {
        JSON = 0,
    };

    static constexpr size_t MAX_TYPED_PATHS = 1000;
    static constexpr size_t MAX_DYNAMIC_PATHS_LIMIT = 10000;
    /// Don't change this constant, it can break backward compatibility.
    static constexpr size_t DEFAULT_MAX_DYNAMIC_PATHS = 1024;
    static constexpr const char * SPECIAL_SUBCOLUMN_NAME_FOR_DISTINCT_PATHS_CALCULATION = "__special_subcolumn_name_for_distinct_paths_calculation";
    /// Reserved subcolumn with the JSON text of the row, present only with `with_source=1`.
    static constexpr const char * SOURCE_SUBCOLUMN_NAME = "__source";
    /// True for the source subcolumn name and the paths nested in it, which are reserved with `with_source=1`.
    static bool isSourceSubcolumnPath(std::string_view path);

    /// Prefix character for sub-object subcolumns, e.g. "^`some`.path.path".
    static constexpr char SUB_OBJECT_SUBCOLUMN_PREFIX = '^';
    /// Prefix character for combined literal+sub-object subcolumns, e.g. "@`some`.path.path".
    static constexpr char COMBINED_SUBCOLUMN_PREFIX = '@';

    /// Build the combined subcolumn name for a given key, e.g. "mykey" -> "@`mykey`".
    /// The key is back-quoted to handle special characters (dots, backticks, etc.).
    static String getCombinedSubcolumnName(const String & key);

    /// Removes from `subcolumn_name` of `type` the type hints (`.:\`Type\``) without which it resolves to the same
    /// subcolumn: a hint on a typed path of the hinted type. Index and key expressions are matched by column name,
    /// so a subcolumn read with and without such a hint must have one name.
    static String removeRedundantTypeHints(const IDataType & type, std::string_view subcolumn_name);

    /// The typed paths by name; the hasher takes a string_view, so a prefix of a name is looked up without a copy.
    using TypedPathsMap = std::unordered_map<String, DataTypePtr, StringHashForHeterogeneousLookup, std::equal_to<>>;

    /// The paths the type drops: its SKIP paths (with the paths inside them) and SKIP REGEXP patterns.
    struct PathsToSkip
    {
        using Paths = std::unordered_set<String, StringHashForHeterogeneousLookup, std::equal_to<>>;

        PathsToSkip(Paths paths_, std::vector<String> regexps_);
        ~PathsToSkip();

        /// `SKIP a` skips `a` and `a.b`, but not `ab`. `partial_match_regexps` is the setting
        /// `type_json_use_partial_match_to_skip_paths_by_regexp`. With `check_parents` a regexp is also matched against
        /// the root and each parent object, for readers of flattened paths; a reader that descends checks each object itself.
        [[nodiscard]] bool shouldSkip(std::string_view path, bool partial_match_regexps, bool check_parents) const;

        [[nodiscard]] const Paths & getPaths() const { return paths; }
        [[nodiscard]] const std::vector<String> & getRegexps() const { return regexps; }
        bool operator==(const PathsToSkip & rhs) const { return paths == rhs.paths && regexps == rhs.regexps; }

    private:
        [[nodiscard]] bool matchesRegexp(std::string_view path, bool partial_match_regexps) const;

        Paths paths;
        std::vector<String> regexps;
        std::vector<std::unique_ptr<re2::RE2>> compiled_regexps;
    };
    using PathsToSkipPtr = std::shared_ptr<const PathsToSkip>;

    explicit DataTypeObject(
        const SchemaFormat & schema_format_,
        TypedPathsMap typed_paths_ = {},
        PathsToSkipPtr paths_to_skip_ = nullptr,
        size_t max_dynamic_paths_ = DEFAULT_MAX_DYNAMIC_PATHS,
        size_t max_dynamic_types_ = DataTypeDynamic::DEFAULT_MAX_DYNAMIC_TYPES,
        std::unordered_set<String> shared_typed_paths_ = {},
        bool with_source_ = false);

    DataTypeObject(const SchemaFormat & schema_format_, size_t max_dynamic_paths_, size_t max_dynamic_types_);

    const char * getFamilyName() const override { return "Object"; }
    String doGetName() const override;
    TypeIndex getTypeId() const override { return TypeIndex::Object; }

    MutableColumnPtr createColumn() const override;

    Field getDefault() const override;

    void insertDefaultInto(IColumn & column) const override;
    bool isDefaultInsertTrivial() const override;

    bool isParametric() const override { return true; }
    bool canBeInsideNullable() const override { return true; }
    bool supportsSparseSerialization() const override { return false; }
    bool canBeInsideSparseColumns() const override { return false; }
    bool isComparable() const override { return true; }
    bool isComparableForEquality() const override { return true; }
    bool haveSubtypes() const override { return true; }

    bool equals(const IDataType & rhs) const override;
    /// Equal except for the set of SHARED typed paths. Such types have identical columns.
    bool equalsIgnoringSharedTypedPaths(const DataTypeObject & rhs) const;

    void updateHashImpl(SipHash & hash) const override;

    size_t getNumberOfChildren() const override { return sorted_typed_paths.size(); }
    const DataTypePtr & getChild(size_t index) const override
    {
        chassert(index < sorted_typed_paths.size());
        return sorted_typed_paths[index].second;
    }

    bool hasDynamicSubcolumnsData() const override { return true; }
    bool hasDynamicStructure() const override { return true; }
    std::unique_ptr<SubcolumnInfo> getDynamicSubcolumnInfo(std::string_view subcolumn_name, const SubstreamData & data, size_t initial_array_level, bool throw_if_null) const override;
    /// A typed path, or a typed path followed by a subcolumn its type knows.
    std::unique_ptr<SubcolumnInfo> getKnownDynamicSubcolumnInfo(std::string_view subcolumn_name, const SubstreamData & data, size_t initial_array_level) const override;
    /// Any name is a valid path, so JSON can claim every name except the ones reserved for the source.
    bool canResolveDynamicSubcolumn(std::string_view subcolumn_name) const override;
    void forEachKnownDynamicSubcolumnName(const SubcolumnNameCallback & callback, size_t array_level) const override;

    SerializationPtr doGetSerialization(const SerializationInfoSettings & settings) const override;

    const SchemaFormat & getSchemaFormat() const { return schema_format; }
    String getSchemaFormatString() const;
    const TypedPathsMap & getTypedPaths() const { return typed_paths; }
    /// Typed paths declared SHARED: stored in the typed shared data of a part instead of separate streams.
    const std::unordered_set<String> & getSharedTypedPaths() const { return shared_typed_paths; }
    bool hasSharedTypedPaths() const { return !shared_typed_paths.empty(); }
    bool isSharedTypedPath(const String & path) const { return shared_typed_paths.contains(path); }

    /// Returns a map from typed-path name to its default serialization, resolved once.
    /// Used by mergedJSONPatch to serialize/deserialize typed-path values without a type tag.
    UnorderedMapWithMemoryTracking<String, SerializationPtr> getTypedPathSerializations() const;
    const PathsToSkipPtr & getPathsToSkip() const { return paths_to_skip; }

    size_t getMaxDynamicTypes() const { return max_dynamic_types; }
    size_t getMaxDynamicPaths() const { return max_dynamic_paths; }

    bool hasSource() const { return with_source; }
    /// The same type with or without the source.
    DataTypePtr getTypeWithSource(bool with_source_) const;

    DataTypePtr getTypeOfNestedObjects() const;
    DataTypePtr getDynamicType() const;

    /// Extracts a combined literal+sub-object subcolumn for the given path as Dynamic.
    /// When skip_null_typed_paths is true, typed paths with NULL values are not considered present:
    /// a parent whose typed descendants are all NULL is absent, while a NULL typed literal still
    /// surfaces a non-empty sub-object. Typed literals are cast to Dynamic so the result type is
    /// always Dynamic (including the empty-sub-object early return).
    ColumnPtr extractCombinedSubcolumn(const String & path, const ColumnPtr & column, bool skip_null_typed_paths) const;

    /// Shared data has type Array(Tuple(String, String)).
    static const DataTypePtr & getTypeOfSharedData();

    /// The JSON text of a row is stored as String.
    static DataTypePtr getTypeOfSource();

private:
    DataTypePtr doCloneWithChildren(const DataTypes & new_children) const override;

    /// With `allow_dynamic_subcolumns` false, resolves only the typed paths and the subcolumns their types know.
    std::unique_ptr<SubcolumnInfo> resolveSubcolumn(
        std::string_view subcolumn_name,
        const SubstreamData & data,
        size_t initial_array_level,
        bool throw_if_null,
        bool allow_dynamic_subcolumns) const;

    /// Don't change these constants, it can break backward compatibility.
    static constexpr size_t NESTED_OBJECT_MAX_DYNAMIC_PATHS_REDUCE_FACTOR = 4;
    static constexpr size_t NESTED_OBJECT_MAX_DYNAMIC_TYPES_REDUCE_FACTOR = 2;

    SchemaFormat schema_format;
    /// Set of paths with types that were specified in type declaration.
    TypedPathsMap typed_paths;
    /// The same typed paths in the canonical order `getChild` and `doCloneWithChildren` agree on.
    /// `typed_paths` is a hash map, so an order has to be imposed rather than read off it, and it is
    /// imposed once here so that enumerating the children does not sort or allocate.
    std::vector<std::pair<String, DataTypePtr>> sorted_typed_paths;
    /// The typed paths declared `SHARED`.
    std::unordered_set<String> shared_typed_paths;
    /// Paths and regular expressions of paths that should be skipped during data parsing.
    PathsToSkipPtr paths_to_skip;
    /// Limit on the number of paths that can be stored as subcolumn.
    size_t max_dynamic_paths;
    /// Limit of dynamic types that should be used for Dynamic columns.
    size_t max_dynamic_types;
    /// If true, the JSON text of each row is stored in a separate String subcolumn.
    bool with_source;
};


}
