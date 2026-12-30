#pragma once

#include <Core/Block.h>
#include <Core/Names.h>
#include <Core/NamesAndAliases.h>
#include <Core/NamesAndTypes.h>
#include <Core/UUID.h>
#include <Interpreters/Context_fwd.h>
#include <Storages/ColumnDefault.h>
#include <Storages/StatisticsDescription.h>
#include <Storages/SubcolumnCodecsDescription.h>
#include <Common/Exception.h>
#include <Common/NamePrompter.h>
#include <Common/SettingsChanges.h>
#include <Common/SharedMutex.h>

#include <Parsers/IAST.h>

#include <boost/multi_index/member.hpp>
#include <boost/multi_index/mem_fun.hpp>
#include <boost/multi_index/hashed_index.hpp>
#include <boost/multi_index/ordered_index.hpp>
#include <boost/multi_index/sequenced_index.hpp>
#include <boost/multi_index_container.hpp>

#include <optional>


namespace DB
{

struct StorageID;
class AccessRights;
class AccessFlags;

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

enum class VirtualsKind : UInt8
{
    None = 0,
    Ephemeral = 1,
    Persistent = 2,
    All = Ephemeral | Persistent,
};

enum class VirtualsMaterializationPlace : UInt8
{
    Reader = 1,
    Plan = 2,
    All = Reader | Plan,
};

struct GetColumnsOptions
{
    enum Kind : UInt8
    {
        None = 0,
        Ordinary = 1,
        Materialized = 2,
        Aliases = 4,
        Ephemeral = 8,
        OrdinaryAndAliases = Ordinary | Aliases,
        AllPhysical = Ordinary | Materialized,
        AllPhysicalAndAliases = AllPhysical | Aliases,
        AllPhysicalAndEphemeral = AllPhysical | Ephemeral,
        All = AllPhysical | Aliases | Ephemeral,
    };

    GetColumnsOptions(Kind kind_) : kind(kind_) {} /// NOLINT(google-explicit-constructor)

    GetColumnsOptions & withSubcolumns(bool value = true)
    {
        with_subcolumns = value;
        with_dynamic_subcolumns = value;
        return *this;
    }

    GetColumnsOptions & withRegularSubcolumns(bool value = true)
    {
        with_subcolumns = value;
        return *this;
    }

    GetColumnsOptions & withVirtuals(VirtualsKind value, VirtualsMaterializationPlace place)
    {
        virtuals_kind = value;
        virtuals_place = place;
        return *this;
    }

    Kind kind;
    VirtualsKind virtuals_kind = VirtualsKind::None;
    VirtualsMaterializationPlace virtuals_place = VirtualsMaterializationPlace::All;

    bool with_subcolumns = false;
    bool with_dynamic_subcolumns = false;
};

/// Description of a single table column (in CREATE TABLE for example).
struct ColumnDescription
{
    String name;
    DataTypePtr type;
    ColumnDefault default_desc;
    String comment;
    ASTPtr codec;
    SubcolumnCodecsDescription subcolumn_codecs;
    SettingsChanges settings;
    ASTPtr ttl;
    ColumnStatisticsDescription statistics;

    ColumnDescription() = default;
    ColumnDescription(const ColumnDescription & other) { *this = other; }
    ColumnDescription & operator=(const ColumnDescription & other);
    /// Not noexcept: the move-assignment clones the codec/TTL ASTs, which allocates and can throw.
    ColumnDescription(ColumnDescription && other) { *this = std::move(other); } /// NOLINT(hicpp-noexcept-move,performance-noexcept-move-constructor)
    ColumnDescription & operator=(ColumnDescription && other); /// NOLINT(hicpp-noexcept-move,performance-noexcept-move-constructor)

    ColumnDescription(String name_, DataTypePtr type_);
    ColumnDescription(String name_, DataTypePtr type_, String comment_);
    ColumnDescription(String name_, DataTypePtr type_, ASTPtr codec_, String comment_);

    bool operator==(const ColumnDescription & other) const;
    bool operator!=(const ColumnDescription & other) const { return !(*this == other); }

    void writeText(WriteBuffer & buf, IAST::FormatState & state, bool include_comment, bool include_codec, bool include_column_uuid = false, UUID column_uuid = UUIDHelpers::Nil) const;
    /// Reads one column description; returns the `COLUMN_UUID` it carries (or `Nil`).
    UUID readText(ReadBuffer & buf);
};


/// Description of multiple table columns (in CREATE TABLE for example).
class ColumnsDescription : public IHints<>
{
public:
    ColumnsDescription() = default;

    /// Mutable cache members (`get_cache_mutex`, `get_cache`) are non-copyable; define
    /// explicit copy / move. Copy discards the cache (it's reproducible); move steals it,
    /// because the cache content is consistent with the columns being transferred.
    ColumnsDescription(const ColumnsDescription & other)
        : IHints<>(other), columns(other.columns), subcolumns(other.subcolumns)
        , column_uuids(other.column_uuids ? std::make_unique<ColumnUUIDs>(*other.column_uuids) : nullptr) {}
    /// Not noexcept: moving a `boost::multi_index_container` allocates the header of the new container, which can throw.
    ColumnsDescription(ColumnsDescription && other) /// NOLINT(hicpp-noexcept-move,performance-noexcept-move-constructor)
        : columns(std::move(other.columns)), subcolumns(std::move(other.subcolumns))
        , column_uuids(std::move(other.column_uuids)), get_cache(std::move(other.get_cache)) {}
    ColumnsDescription & operator=(const ColumnsDescription & other);
    ColumnsDescription & operator=(ColumnsDescription && other) noexcept;

    static ColumnsDescription fromNamesAndTypes(NamesAndTypes ordinary);

    explicit ColumnsDescription(NamesAndTypesList ordinary, bool with_subcolumns = true);

    ColumnsDescription(std::initializer_list<ColumnDescription> ordinary);

    explicit ColumnsDescription(const std::vector<ColumnDescription> & ordinary);

    explicit ColumnsDescription(NamesAndTypesList ordinary, NamesAndAliases aliases);

    void setAliases(NamesAndAliases aliases);

    /// `after_column` can be a Nested column name;
    void add(ColumnDescription column, const String & after_column = String(), bool first = false, bool add_subcolumns = true);
    /// Adds a column at the end if a column with the same name doesn't exist.
    void addIfNotExists(ColumnDescription column);
    /// `column_name` can be a Nested column name;
    void remove(const String & column_name);

    /// Rename column. column_from and column_to cannot be nested columns.
    /// TODO add ability to rename nested columns
    void rename(const String & column_from, const String & column_to);

    /// NOTE Must correspond with Nested::flatten function.
    void flattenNested(); /// TODO: remove, insert already flattened Nested columns.

    bool operator==(const ColumnsDescription & other) const { return toString(false) == other.toString(false); }
    bool operator!=(const ColumnsDescription & other) const { return !(*this == other); }

    auto begin() const { return columns.begin(); }
    auto end() const { return columns.end(); }

    NamesAndTypesList get(const GetColumnsOptions & options) const;
    NamesAndTypesList getByNames(const GetColumnsOptions & options, const Names & names) const;

    NamesAndTypesList getOrdinary() const;
    NamesAndTypesList getMaterialized() const;
    NamesAndTypesList getInsertable() const; /// ordinary + ephemeral
    NamesAndTypesList getAliases() const;
    NamesAndTypesList getEphemeral() const;
    NamesAndTypesList getAllPhysical() const; /// ordinary + materialized.
    NamesAndTypesList getAll() const; /// ordinary + materialized + aliases + ephemeral
    /// A copy with the `EPHEMERAL` columns made ordinary. A `StorageSnapshot` does not resolve `EPHEMERAL` columns, so an
    /// expression evaluated on insert (`DEFAULT`, `MATERIALIZED`), which can read them, is analyzed over a `StorageDummy` of these.
    ColumnsDescription withEphemeralColumnsAsOrdinary() const;
    /// Returns .size0/.null/...
    NamesAndTypesList getSubcolumns(const String & name_in_storage) const;
    /// Returns column_name.*
    NamesAndTypesList getNested(const String & column_name) const;

    using ColumnTTLs = std::unordered_map<String, ASTPtr>;
    ColumnTTLs getColumnTTLs() const;
    /// Only what a definition without a column list stores: names, types re-created from their names, and defaults.
    ColumnsDescription cloneNamesTypesAndDefaults() const;
    /// Drops every column TTL, leaving the rest of each column as it is.
    void clearColumnTTLs();
    void clearSubcolumnCodecs();
    /// Drops every column TTL and puts each column back through the checks that `add` runs.
    void resetColumnTTLs();

    bool has(const String & column_name) const;
    bool hasNested(const String & column_name) const;
    bool hasSubcolumn(GetColumnsOptions::Kind kind, const String & column_name) const;
    const ColumnDescription & get(const String & column_name) const;
    const ColumnDescription * tryGet(const String & column_name) const;

    /// The identity (`COLUMN_UUID`) of a column, preserved across `RENAME COLUMN`. Stored next to the
    /// descriptions, not inside them: the map is allocated only when a table actually uses identities, so a
    /// table without them pays nothing per column. `Nil` when the column has no identity.
    UUID getUUID(const String & column_name) const;
    void setUUID(const String & column_name, UUID uuid);
    void resetColumnUUIDs();
    /// Copies the identities of columns present in both descriptions, matching them by name.
    void preserveColumnUUIDsFrom(const ColumnsDescription & other);

    /// Every nonzero column UUID has to identify exactly one column of the table. The check is not done
    /// in `setUUID`/`parse`, so stored metadata stays loadable and setting an identity stays O(1).
    void validateColumnUUIDsUnique() const;

    template <typename F>
    void modify(const String & column_name, F && f)
    {
        modify(column_name, String(), false, std::forward<F>(f));
    }

    template <typename F>
    void modify(const String & column_name, const String & after_column, bool first, F && f)
    {
        auto it = columns.get<1>().find(column_name);
        if (it == columns.get<1>().end())
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot find column {} in ColumnsDescription{}",
                            column_name, getHintsMessage(column_name));
        }

        removeSubcolumns(it->name);
        if (!columns.get<1>().modify(it, std::forward<F>(f)))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot modify ColumnDescription for column {}: column name cannot be changed", column_name);

        invalidateGetCache();
        /// Aliases don't have real subcolumns, they are derived from the expression.
        if (it->default_desc.kind != ColumnDefaultKind::Alias)
            addSubcolumns(it->name, it->type);
        modifyColumnOrder(column_name, after_column, first);
    }

    Names getNamesOfPhysical() const;

    /// Returns the column names to pass to the `SELECT` access check on `table_id` when a query reads `column_names`.
    /// A subcolumn (e.g. `t.a` for a `Tuple` column `t`) inherits the grants of its column, so it is mapped to the
    /// parent storage column and `GRANT SELECT(t)` covers `t.a`, `t.b`, etc. This includes dynamic subcolumns of
    /// `Dynamic` / `JSON` / dynamic `Map` columns (e.g. `json.a.b`), which are resolved by the same type-aware,
    /// first-matching-prefix logic as identifier resolution, so the check authorizes exactly the column the query
    /// reads from. A grant or revoke on the exact subcolumn name takes precedence over its column, so such a
    /// subcolumn is returned unchanged. Names that are not subcolumns (real columns, including columns literally
    /// containing a dot, or unknown names such as virtual columns) are returned unchanged. A column of a flattened
    /// `Nested` structure without a grant or revoke of its own is checked as the structure name when that name is
    /// denied, so `REVOKE SELECT(n)` applies to its columns. The result is deduplicated while preserving the order of
    /// first appearance.
    Names getColumnNamesForSelectAccessCheck(const Names & column_names, const ContextPtr & context, const StorageID & table_id) const;

    /// Returns the names `n` of the flattened `Nested` structures the column `n.x` may belong to: every prefix of its
    /// name ending before a dot that is not itself a column, as the name of a `Nested` column may contain a dot. None
    /// for a column whose type is not `Array`; a name that is not a column here may belong to any of them.
    Names getFlattenedNestedNames(const String & column_name) const;

    /// Returns the names of the real subcolumns of the column `column_name` that have a grant of `flags` on their exact
    /// name which they do not inherit from the column (e.g. ``GRANT SELECT(`json.a`)`` without a grant on `json`).
    /// Grants are matched by name only, so a granted name is returned only if it resolves, by the same type-aware
    /// resolution as identifiers (including dynamic paths of `JSON` / `Dynamic` / `Map`), to a subcolumn of this column.
    Names getSubcolumnsWithExplicitGrant(
        const AccessRights & access_rights,
        const AccessFlags & flags,
        const String & database,
        const String & table,
        const String & column_name) const;

    bool hasPhysical(const String & column_name) const;
    bool hasNotAlias(const String & column_name) const;
    bool hasAlias(const String & column_name) const;
    bool hasColumnOrSubcolumn(GetColumnsOptions::Kind kind, const String & column_name) const;
    bool hasColumnOrNested(GetColumnsOptions::Kind kind, const String & column_name) const;

    bool hasOnlyOrdinary() const;

    NameAndTypePair getPhysical(const String & column_name) const;
    NameAndTypePair getColumnOrSubcolumn(GetColumnsOptions::Kind kind, const String & column_name) const;
    NameAndTypePair getColumn(const GetColumnsOptions & options, const String & column_name) const;

    std::optional<NameAndTypePair> tryGetPhysical(const String & column_name) const;
    std::optional<NameAndTypePair> tryGetColumnOrSubcolumn(GetColumnsOptions::Kind kind, const String & column_name) const;
    std::optional<NameAndTypePair> tryGetColumn(const GetColumnsOptions & options, const String & column_name) const;

    /// A subcolumn that an expression over the columns of the table requires, extracted from a block of these columns.
    /// The name is resolved as the table resolves it, not by the first column of the block that offers such a
    /// subcolumn: next to a `JSON` column `a` and a `Tuple` column `a.x`, the subcolumn `a.x.y` is the element of
    /// `a.x`, not the path `x.y` of `a`. A name that the table does not resolve is looked up in the block.
    ColumnWithTypeAndName getSubcolumnFromBlock(const Block & block, const String & subcolumn_name) const;

    /// A subcolumn of any column by its full name (`payload.ts`). Nothing for the name of a column or for an unknown name.
    std::optional<NameAndTypePair> tryGetSubcolumn(const String & subcolumn_name) const;

    std::optional<const ColumnDescription> tryGetColumnOrSubcolumnDescription(GetColumnsOptions::Kind kind, const String & column_name) const;
    std::optional<const ColumnDescription> tryGetColumnDescription(const GetColumnsOptions & options, const String & column_name) const;

    ColumnDefaults getDefaults() const;
    bool hasDefault(const String & column_name) const;
    bool hasDefaults() const;
    std::optional<ColumnDefault> getDefault(const String & column_name) const;

    /// Does column has non default specified compression codec, for the column itself or for any of its subcolumns
    bool hasCompressionCodec(const String & column_name) const;

    /// Does the column's compression codec pipeline contain a `Default` stage (`CODEC(Default)`,
    /// `CODEC(Delta, Default)`, ...)? Such a column carries a codec descriptor (so
    /// `hasCompressionCodec` is true), yet its generic-compression stage is the part's default
    /// codec, so its `.bin` proves the default codec family - unlike a column with an explicit
    /// non-default codec.
    bool hasExplicitDefaultCompressionCodec(const String & column_name) const;

    /// Subcolumn codecs are written as `CODEC name (...)` lines after the columns.
    /// `include_codecs = false` is for readers that need only names, types and defaults, such as older clients.
    String toString(bool include_comments, bool include_codecs = true, bool include_column_uuids = false) const;
    static ColumnsDescription parse(const String & str);

    size_t size() const
    {
        return columns.size();
    }

    bool empty() const
    {
        return columns.empty();
    }

    VectorWithMemoryTracking<String> getAllRegisteredNames() const override;

    /// Column identities (`COLUMN_UUID`), keyed by name. Allocated only when a table uses identities.
    using ColumnUUIDs = std::unordered_map<String, UUID>;

    /// Keep the sequence of columns and allow to lookup by name.
    using ColumnsContainer = boost::multi_index_container<
        ColumnDescription,
        boost::multi_index::indexed_by<
            boost::multi_index::sequenced<>,
            boost::multi_index::ordered_unique<boost::multi_index::member<ColumnDescription, String, &ColumnDescription::name>>>>;

    using SubcolumnsContainter = boost::multi_index_container<
        NameAndTypePair,
        boost::multi_index::indexed_by<
            boost::multi_index::hashed_unique<boost::multi_index::member<NameAndTypePair, String, &NameAndTypePair::name>>,
            boost::multi_index::hashed_non_unique<boost::multi_index::const_mem_fun<NameAndTypePair, String, &NameAndTypePair::getNameInStorage>>>>;

private:
    ColumnsContainer columns;

    /// Subcolumns are not nested columns.
    ///
    /// Example of subcolumns:
    /// - .size0 for Array
    /// - .null  for Nullable
    ///
    /// While nested columns have form like foo.bar
    SubcolumnsContainter subcolumns;

    /// Lazy: null for every table that does not carry column identities.
    std::unique_ptr<ColumnUUIDs> column_uuids;

    void modifyColumnOrder(const String & column_name, const String & after_column, bool first);
    void addSubcolumnsToList(NamesAndTypesList & source_list, const GetColumnsOptions & options) const;

    void addSubcolumns(const String & name_in_storage, const DataTypePtr & type_in_storage);
    void removeSubcolumns(const String & name_in_storage);

    std::optional<NameAndTypePair> tryGetDynamicSubcolumn(const String & column_name, const GetColumnsOptions & options) const;

    /// `NamesAndTypesList get(const GetColumnsOptions &) const` is called repeatedly with
    /// the same options across analyzer and planner of every query, and rebuilding the
    /// result iterates the columns multi-index plus runs `addSubcolumnsToList` on every row.
    /// The cache lives on `ColumnsDescription` (which is owned by an immutable
    /// `StorageInMemoryMetadata` snapshot) so the result is reused across queries on the
    /// same metadata version. Any method that alters `columns` or `subcolumns` calls
    /// `invalidateGetCache`.
    struct GetCacheKey
    {
        UInt8 kind;
        UInt8 virtuals_kind;
        UInt8 virtuals_place;
        UInt8 flags; /// bit 0: with_subcolumns, bit 1: with_dynamic_subcolumns
        bool operator==(const GetCacheKey & other) const = default;
    };
    static GetCacheKey makeGetCacheKey(const GetColumnsOptions & options);
    void invalidateGetCache() const;

    mutable SharedMutex get_cache_mutex;
    /// `vector` rather than `unordered_map`: distinct `GetCacheKey`s per `ColumnsDescription`
    /// are bounded by a handful in practice, and a contiguous linear scan over a 4-byte
    /// trivially-comparable key beats hashing + bucket indirection at this size.
    mutable std::vector<std::pair<GetCacheKey, std::shared_ptr<const NamesAndTypesList>>> get_cache;
};

class ASTColumnDeclaration;

struct DefaultExpressionsInfo
{
    ASTPtr expr_list = nullptr;
    bool has_columns_with_default_without_type = false;
    /// Names of columns whose stored value is computed from a default expression (DEFAULT,
    /// MATERIALIZED). ALIAS (read-time) and EPHEMERAL (a non-stored insert input) are not included.
    NameSet insert_time_default_columns;
};

/// If the column carries a `Quantized(...)` codec, attaches the serialization that writes the quantized companion stream
/// and exposes the `<column>.quantized` subcolumn. `ColumnsDescription::add` does this itself; it is needed when
/// the codec is set on a column that is already added. The customization is attached to this column's own
/// (freshly parsed, non-shared) type instance, so it does not affect any other column of the same type.
void attachQuantizeSerializationIfNeeded(ColumnDescription & column);

/// Restore the Quantized(...) subcolumns on columns parsed from a part's columns.txt.
void attachQuantizeSerializations(NamesAndTypesList & columns, const ColumnsDescription & metadata);

void getDefaultExpressionInfoInto(const ASTColumnDeclaration & col_decl, const DataTypePtr & data_type, DefaultExpressionsInfo & info);

/// Validate default expressions and corresponding types compatibility, i.e.
/// default expression result can be cast to column_type. Also checks, that we
/// don't have strange constructions in default expression like SELECT query or
/// arrayJoin function.
/// insert_time_default_columns lists the DEFAULT/MATERIALIZED columns whose stored value is computed
/// from the expression; their expressions must not reference virtual columns.
/// With `reject_always_failing_defaults`, `validateColumnsDefaultsAndGetSampleBlock` also rejects the defaults that fail
/// every time they are computed.
void validateColumnsDefaults(ASTPtr default_expr_list, const NamesAndTypesList & all_columns, ContextPtr context, const NameSet & insert_time_default_columns = {});
Block validateColumnsDefaultsAndGetSampleBlock(
    ASTPtr default_expr_list,
    const NamesAndTypesList & all_columns,
    ContextPtr context,
    const NameSet & insert_time_default_columns = {},
    bool reject_always_failing_defaults = false);

/// Whether a PREWHERE contract (`IStorage::supportedPrewhereColumns`, a set of top-level names)
/// admits `column_name`: directly, or - when `include_subcolumns` is set
/// (`IStorage::supportedPrewhereColumnsIncludeSubcolumns`) - as a subcolumn riding its origin
/// column: a read of `json.a` is delegated exactly like a read of `json`, and subcolumn sets
/// (JSON paths) are open-ended, so the contract can only ever enumerate origins.
bool prewhereSupportedColumnsContain(
    const NameSet & supported_columns, bool include_subcolumns, const ColumnsDescription & columns, const String & column_name);

class IStorage;

/// Whether the read of `storage` can evaluate a row policy over `required_columns` as its row-level filter.
/// A remote storage ships only query text and would drop it. Wrappers (Merge, Buffer) re-derive it against
/// their children's types, so every column must be in the PREWHERE contract.
bool canPushDownRowPolicyFilter(const IStorage & storage, const ColumnsDescription & columns, const Names & required_columns);

}
