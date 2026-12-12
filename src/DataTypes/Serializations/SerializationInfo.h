#pragma once

#include <Core/MergeTreeSerializationEnums.h>
#include <Core/NamesAndTypes.h>
#include <Core/Types_fwd.h>
#include <DataTypes/Serializations/ISerialization.h>
#include <DataTypes/Serializations/SerializationInfoSettings.h>

#include <map>
#include <vector>

namespace Poco::JSON
{
class Object;
}

namespace DB
{

class ReadBuffer;
class ReadBuffer;
class WriteBuffer;
class NamesAndTypesList;
class Block;

/** Contains information about kind of serialization of column and its subcolumns.
 *  Also contains information about content of columns,
 *  that helps to choose kind of serialization of column.
 *
 *  Currently has only information about number of default rows,
 *  that helps to choose sparse serialization.
 *
 *  Should be extended, when new kinds of serialization will be implemented.
 */
class SerializationInfo
{
public:
    using Settings = SerializationInfoSettings;

    struct Data
    {
        size_t num_rows = 0;
        size_t num_defaults = 0;

        /// True when `num_defaults` was counted exactly rather than sampled. Consumers
        /// that would produce wrong results from a sampled estimate (trivial count
        /// rewrite, sparsity pruning) must require this flag.
        bool exact_num_defaults = false;

        /// Number of aggregated infos (e.g. parts) that contribute a LowCardinality kind. Used by the
        /// per-table serialization hint to stop reporting LowCardinality once the last such part is gone.
        /// Maintained only when aggregating infos (`SerializationInfo::add`/`remove`); not serialized.
        /// Every column of every part holds a `Data`, so the counter is 32-bit and placed after the flag
        /// to fit into the padding instead of growing the structure.
        UInt32 num_low_cardinality_parts = 0;

        /// `exact` controls whether `num_defaults` is computed precisely (O(rows)
        /// per column, sets `exact_num_defaults`) or sampled (cheap, leaves the flag
        /// at its current value).
        void add(const IColumn & column, bool exact);
        void add(const Data & other);
        void remove(const Data & other);
        void addDefaults(size_t length);
    };

    SerializationInfo(ISerialization::KindStack kind_stack_, const SerializationInfoSettings & settings_);
    SerializationInfo(ISerialization::KindStack kind_stack_, const SerializationInfoSettings & settings_, const Data & data_);

    virtual ~SerializationInfo() = default;

    [[nodiscard]] virtual bool hasCustomSerialization() const { return kind_stack.size() > 1; }
    [[nodiscard]] virtual bool structureEquals(const SerializationInfo & rhs) const { return typeidEquals(typeid(*this), typeid(rhs)); }

    virtual void add(const IColumn & column);
    virtual void add(const SerializationInfo & other);
    virtual void remove(const SerializationInfo & other);
    virtual void addDefaults(size_t length);
    virtual void replaceData(const SerializationInfo & other);

    [[nodiscard]] virtual std::shared_ptr<SerializationInfo> clone() const;

    [[nodiscard]] virtual std::shared_ptr<SerializationInfo> createWithType(
        const IDataType & old_type,
        const IDataType & new_type,
        const SerializationInfoSettings & new_settings) const;

    virtual void serialializeKindStackBinary(WriteBuffer & out) const;

    /// Reads the kind stacks, then checks them with `checkKindStacks`.
    void deserializeFromKindsBinary(ReadBuffer & in, ISerialization::KindSet allowed_kinds);

    /// Only reads the kind stacks, without a check. Use `deserializeFromKindsBinary` to read and check.
    virtual void readKindStacksBinary(ReadBuffer & in);

    /// Checks the kind stack with `ISerialization::checkKindStack`. Subclasses also check the stacks of their elements.
    virtual void checkKindStacks(ISerialization::KindSet allowed_kinds) const;

    virtual void writeJSON(WriteBuffer & out, const String * name) const;
    virtual void toJSON(Poco::JSON::Object & object) const;
    /// Only parses the object and does not check the kind stacks. To read a stored info, use `SerializationInfoByName::readJSON`.
    virtual void fromJSON(const Poco::JSON::Object & object);

    /// Rejects a kind stack that is not legal for @type, e.g. the automatic `LowCardinality` kind for a column
    /// that is not `String` or `FixedString`. Must be called after reading a kind stack from untrusted data
    /// (the `Native` format, `serialization.json`), because the binary and JSON readers check only its shape.
    virtual void checkKindStackForType(const IDataType & type) const;

    void setKindStack(ISerialization::KindStack kind_stack_) { kind_stack = kind_stack_; }
    /// Forgets that any aggregated info contributed a `LowCardinality` kind (see `add`) and re-derives
    /// the kind stack from the accumulated data alone, so that the kind of an aggregated info can be
    /// chosen anew instead of being inherited. Used when a merge or a mutation re-evaluates automatic
    /// `LowCardinality` serialization for the part it is about to write: without the reset a single
    /// encoded source part would keep the result encoded and would also outvote sparse serialization.
    void resetLowCardinality();
    void appendToKindStack(ISerialization::Kind kind) { kind_stack.push_back(kind); }
    [[nodiscard]] const SerializationInfoSettings & getSettings() const { return settings; }
    [[nodiscard]] const Data & getData() const { return data; }
    [[nodiscard]] const ISerialization::KindStack & getKindStack() const { return kind_stack; }

    static ISerialization::KindStack chooseKindStack(const Data & data, const SerializationInfoSettings & settings);

    /// The kinds that MergeTree writes to the disk. Other kinds are only for data in memory and Native.
    static constexpr ISerialization::KindSet persistent_kinds{
        ISerialization::Kind::DEFAULT, ISerialization::Kind::SPARSE, ISerialization::Kind::LOW_CARDINALITY};

protected:
    virtual void writeJSONFields(WriteBuffer & out, const String * name) const;

    const SerializationInfoSettings settings;

    ISerialization::KindStack kind_stack;
    Data data;
};

using SerializationInfoPtr = std::shared_ptr<const SerializationInfo>;
using MutableSerializationInfoPtr = std::shared_ptr<SerializationInfo>;

using SerializationInfos = std::vector<SerializationInfoPtr>;
using MutableSerializationInfos = std::vector<MutableSerializationInfoPtr>;

/// The order is important because info is serialized to part metadata.
class SerializationInfoByName : public std::map<String, MutableSerializationInfoPtr>
{
public:
    using Settings = SerializationInfoSettings;

    explicit SerializationInfoByName(const Settings & settings_);
    SerializationInfoByName(const NamesAndTypesList & columns, const Settings & settings_);

    void add(const Block & block);
    void add(const SerializationInfoByName & other);
    void add(const String & name, const SerializationInfo & info);

    void remove(const SerializationInfoByName & other);
    void remove(const String & name, const SerializationInfo & info);

    [[nodiscard]] SerializationInfoPtr tryGet(const String & name) const;
    MutableSerializationInfoPtr tryGet(const String & name);
    [[nodiscard]] ISerialization::KindStack getKindStack(const String & column_name) const;

    /// Takes data from @other, but keeps current serialization kinds.
    /// If column exists in @other infos, but not in current infos,
    /// it's cloned to current infos.
    void replaceData(const SerializationInfoByName & other);

    void writeJSON(WriteBuffer & out) const;

    [[nodiscard]] SerializationInfoByName clone() const;

    [[nodiscard]] const Settings & getSettings() const { return settings; }

    [[nodiscard]] MergeTreeSerializationInfoVersion getVersion() const;

    [[nodiscard]] bool needsPersistence() const;

    /// Describes a column that is absent from the part's data files and whose
    /// values are the recorded type's default.
    struct MissingColumnInfo
    {
        String name;
        String type_name; /// type whose default was frozen when the part was written

        bool operator<(const MissingColumnInfo & rhs) const { return name < rhs.name; }
        bool operator==(const MissingColumnInfo & rhs) const { return name == rhs.name && type_name == rhs.type_name; }
    };
    using MissingColumns = std::vector<MissingColumnInfo>;

    [[nodiscard]] const MissingColumns & getMissingColumns() const { return missing_columns; }
    void setMissingColumns(MissingColumns columns);

    [[nodiscard]] bool isMissingColumn(const String & name) const;
    [[nodiscard]] const MissingColumnInfo * getMissingColumnInfo(const String & name) const;

    /// Rejects a kind stack that is not valid for data on the disk (see `SerializationInfo::persistent_kinds`).
    static SerializationInfoByName readJSON(const NamesAndTypesList & columns, ReadBuffer & in);

    static SerializationInfoByName readJSONFromString(const NamesAndTypesList & columns, const std::string & str);

private:
    /// This field stores all configuration options that are not tied to a
    /// specific column entry in `SerializationInfoByName`. For example:
    /// - Per-type serialization versions (`types_serialization_versions`), e.g.,
    ///   specifying different versions for `String` or other types.
    ///
    /// Design notes:
    /// - We intentionally keep such options out of `SerializationInfo::Data`,
    ///   because the mere existence of a `SerializationInfo` entry triggers
    ///   sparse encoding logic. This would produce misleading content in
    ///   `serializations.json` for types that do not support sparse encoding.
    ///
    /// - By storing them centrally in `settings`, we avoid polluting
    ///   per-column entries and maintain a clear separation between
    ///   "global defaults" and "per-column overrides".
    ///
    /// - The default constructor was removed. Constructors now require
    ///   explicit `SerializationInfoSettings`, ensuring that in MergeTree
    ///   or other engines, the correct settings must always be provided for
    ///   consistent serialization behavior.
    Settings settings;
    MissingColumns missing_columns; /// sorted by name for deterministic serialization
};

}
