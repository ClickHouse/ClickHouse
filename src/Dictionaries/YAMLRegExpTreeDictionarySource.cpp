#include <Dictionaries/YAMLRegExpTreeDictionarySource.h>

#include <cstdlib>
#include <iterator>
#include <memory>
#include <optional>
#include <string>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Poco/Logger.h>
#include <Core/ColumnWithTypeAndName.h>
#include <DataTypes/DataTypeArray.h>

#include <base/types.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/IColumn.h>

#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/Serializations/ISerialization.h>

#include <Core/ColumnsWithTypeAndName.h>

#include <Dictionaries/DictionarySourceFactory.h>
#include <Dictionaries/DictionarySourceHelpers.h>
#include <Dictionaries/DictionaryStructure.h>

#include <Interpreters/Context.h>
#include <Processors/Sources/SourceFromSingleChunk.h>

#include <Poco/Util/AbstractConfiguration.h>

#include <Common/Config/YAMLReader.h>
#include <Common/StringWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/checkStackSize.h>
#include <Common/filesystemHelpers.h>
#include <Common/logger_useful.h>

namespace DB
{

[[clang::no_destroy]] inline const String kYAMLRegExpTreeDictionarySource = "YAMLRegExpTreeDictionarySource";
inline const String kYAMLRegExpTree = "yamlregexptree";

namespace ErrorCodes
{
    extern const int SUPPORT_IS_DISABLED;
    extern const int INCORRECT_DICTIONARY_DEFINITION;
    extern const int INVALID_CONFIG_PARAMETER;
}

void registerDictionarySourceYAMLRegExpTree(DictionarySourceFactory & factory);
void registerDictionarySourceYAMLRegExpTree(DictionarySourceFactory & factory)
{
    auto create_table_source = [=](const String & /*name*/,
                                   const DictionaryStructure & dict_struct,
                                   const Poco::Util::AbstractConfiguration & config,
                                   const String & config_prefix,
                                   Block & ,
                                   ContextPtr global_context,
                                   const String &,
                                   bool created_from_ddl) -> DictionarySourcePtr
    {
        if (dict_struct.has_expressions)
        {
            throw Exception(
                ErrorCodes::SUPPORT_IS_DISABLED, "Dictionary source of type `{}` does not support attribute expressions", kYAMLRegExpTree);
        }

        if (!dict_struct.key.has_value() || dict_struct.key.value().size() != 1 || (*dict_struct.key)[0].type->getName() != "String")
        {
            throw Exception(ErrorCodes::INCORRECT_DICTIONARY_DEFINITION,
                            "dictionary source `{}` should have one primary key with string value "
                            "to represent regular expressions", kYAMLRegExpTree);
        }

        const auto & filepath = config.getString(config_prefix + "." + kYAMLRegExpTree + ".path");

        const auto & context = copyContextAndApplySettingsFromDictionaryConfig(global_context, config, config_prefix);

        return std::make_unique<YAMLRegExpTreeDictionarySource>(filepath, dict_struct, context, created_from_ddl);
    };

    factory.registerSource(kYAMLRegExpTree, create_table_source, SecretArgumentsSpec{}, Documentation{
        .description = R"DOCS_MD(
# YAMLRegExpTree dictionary source

<CloudNotSupportedBadge/>

The `YAMLRegExpTree` source loads a regular expression tree from a YAML file on the local filesystem.
It is designed exclusively for use with the [`regexp_tree`](/reference/statements/create/dictionary/layouts/regexp-tree) dictionary layout
and provides hierarchical regex-to-attribute mappings for pattern-based lookups such as user agent parsing.

<Note>
The `YAMLRegExpTree` source is only available in ClickHouse Open Source.
For ClickHouse Cloud, export the dictionary to CSV and load it via a [ClickHouse table source](/reference/statements/create/dictionary/sources/clickhouse) instead.
See [Using regexp_tree dictionaries in ClickHouse Cloud](/reference/statements/create/dictionary/layouts/regexp-tree#use-regular-expression-tree-dictionary-in-clickhouse-cloud) for details.
</Note>

## Configuration {#configuration}

```sql
CREATE DICTIONARY regexp_dict
(
    regexp String,
    name String,
    version String
)
PRIMARY KEY(regexp)
SOURCE(YAMLRegExpTree(PATH '/var/lib/clickhouse/user_files/regexp_tree.yaml'))
LAYOUT(regexp_tree)
LIFETIME(0);
```

Setting fields:

| Setting | Description |
|---------|-------------|
| `PATH`  | The absolute path to the YAML file containing the regular expression tree. When created via DDL, the file must be in the `user_files` directory. Since version 26.12, creating it also needs the `READ ON FILE` grant. |

## YAML file structure {#yaml-file-structure}

The YAML file contains a list of regular expression tree nodes. Each node can have attributes and child nodes, forming a hierarchy:

```yaml
- regexp: 'Linux/(\d+[\.\d]*).+tlinux'
  name: 'TencentOS'
  version: '\1'

- regexp: '\d+/tclwebkit(?:\d+[\.\d]*)'
  name: 'Android'
  versions:
    - regexp: '33/tclwebkit'
      version: '13'
    - regexp: '3[12]/tclwebkit'
      version: '12'
    - regexp: '30/tclwebkit'
      version: '11'
    - regexp: '29/tclwebkit'
      version: '10'
```

Each node has the following structure:

- **`regexp`**: The regular expression for this node.
- **attributes**: User-defined dictionary attributes (e.g. `name`, `version`). Attribute values may contain **back references** to capture groups in the regular expression, written as `\1` or `$1` (numbers 1-9). These are replaced with the matched capture group at query time.
- **child nodes**: A list of children, each with its own attributes and optionally more children. The name of the child list is arbitrary (e.g. `versions` above). String matching proceeds depth-first: if a string matches a node, its children are also checked. Attributes of the deepest matching node take precedence, overriding equally named parent attributes.

## Related pages {#related-pages}

- [regexp_tree dictionary layout](/reference/statements/create/dictionary/layouts/regexp-tree) — layout configuration, query examples, and matching modes
- [dictGet](/reference/functions/regular-functions/ext-dict-functions#dictGet), [dictGetAll](/reference/functions/regular-functions/ext-dict-functions#dictGetAll) — functions for querying regexp tree dictionaries
)DOCS_MD",
        .syntax = "SOURCE(YAMLRegExpTree(PATH '/path/to/file.yaml'))",
        .related = {}});
}

}

namespace DB
{

/**
*   Configuration allowed fields
*
*   Example:
*   ```
*   - regexp: "MSIE (\\d+)"
*     attr1: "Vecna"
*     attr2: 22.8
*     (arbitrary name not in attribution list): # nested match node for subpattern
*           - regexp: "Windows"
*             attr2: 22.9
*           - regexp: "Linux"
*           ...
*   ```
*/

static const std::string kMatch = "match";
static const std::string kRegExp = "regexp";

/**
*   The data can be loaded from table (using any available dictionary source) with the following structure:
*   ```
*   id UInt64,
*   parent_id UInt64,
*   regexp String,
*   keys array<String>,
*   values array<String>,
*/

const std::string kId = "id";
const std::string kParentId = "parent_id";
const std::string kKeys = "keys";
const std::string kValues = "values";


struct MatchNode
{
    UInt64 id{};
    UInt64 parent_id{};
    StringWithMemoryTracking reg_exp;
    VectorWithMemoryTracking<Field> keys;
    VectorWithMemoryTracking<Field> values;
};

struct ResultColumns
{
    MutableColumnPtr ids = ColumnUInt64::create();
    MutableColumnPtr parent_ids = ColumnUInt64::create();
    MutableColumnPtr reg_exps = ColumnString::create();
    MutableColumnPtr keys = ColumnArray::create(ColumnString::create());
    MutableColumnPtr values = ColumnArray::create(ColumnString::create());
    ResultColumns() = default;
};

/// The order of this hash table gives the order of the attributes in the dictionary and the ids of the nested rules,
/// so it is the same hash table as before.
using StringToNode = UnorderedMapWithMemoryTracking<String, const YAMLNode *>;

/// The keys come from the file and the hash is not seeded, so keys with colliding hashes could make the insertions quadratic.
/// Random keys fill a bucket with this many keys with a negligible probability.
static constexpr size_t MAX_KEYS_IN_BUCKET = 64;

/// `yaml-cpp` kept the values of a rule in a map of `YAML::Node`, and a repeated key assigned the new value to the node of the
/// previous one, so every alias of that node read the new value afterwards, also in the rules after it. Such a node reads as
/// the node that was assigned to it, and not as the nodes assigned to that node later.
using NodeTargets = UnorderedMapWithMemoryTracking<const YAMLNode *, const YAMLNode *>;

/// The state of reading the rules of a document.
struct RuleReader
{
    explicit RuleReader(const YAMLNode & root)
        : max_nodes(root.expanded_size + YAMLDocument::max_nodes_from_aliases)
        , max_bytes(root.expanded_bytes + YAMLDocument::max_bytes_from_aliases)
    {
    }

    NodeTargets targets;

    /// A repeated key makes the aliases of a node read a node that can be larger than the node in the text, so the reader
    /// of the document could not limit what the rules expand into. Without repeated keys, the rules visit at most the nodes
    /// and the bytes of the document with the aliases expanded, and repeated keys can add as much as aliases can.
    UInt64 max_nodes;
    UInt64 max_bytes;
    UInt64 nodes = 0;
    UInt64 bytes = 0;

    void count(UInt64 node_count, UInt64 byte_count)
    {
        nodes += node_count;
        bytes += byte_count;
        if (nodes > max_nodes || bytes > max_bytes)
            throw Exception(
                ErrorCodes::INVALID_CONFIG_PARAMETER,
                "The YAML match rules expand into more than {} nodes or {} bytes through repeated keys", max_nodes, max_bytes);
    }
};

static const YAMLNode & resolve(const YAMLNode & node, const NodeTargets & targets)
{
    auto it = targets.find(&node);
    return it == targets.end() ? node : *it->second;
}

static void checkBucket(const StringToNode & map, size_t bucket)
{
    if (map.bucket_size(bucket) > MAX_KEYS_IN_BUCKET)
        throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER, "Too many keys of a YAML match rule have the same hash");
}

static std::unique_ptr<YAMLDocument> loadYAML(const String & filepath)
{
    return std::make_unique<YAMLDocument>(readYAMLFile(filepath), fmt::format("Failed to parse YAML-configuration file {}", filepath));
}

/// The text of a scalar, or `null` for a null node.
static String asString(const YAMLNode & node)
{
    if (node.isNull())
        return "null";
    if (!node.isScalar())
        throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER, "A key or an attribute of a YAML match rule must be a string");
    return node.scalar;
}

static StringToNode parseYAMLMap(const YAMLNode & node, RuleReader & reader)
{
    StringToNode result;
    NodeTargets & targets = reader.targets;

    for (const auto & [key, value] : node.pairs)
    {
        String name = asString(resolve(*key, targets));
        reader.count(2, name.size());
        if (!result.empty() && result.bucket_size(result.bucket(name)) >= MAX_KEYS_IN_BUCKET)
            throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER, "Too many keys of a YAML match rule have the same hash");
        size_t bucket_count = result.bucket_count();
        auto [it, inserted] = result.try_emplace(std::move(name), value);
        if (!inserted)
        {
            /// As `yaml-cpp` did, the node of the previous value takes the new value, unless both already read as the same node:
            /// then the assignment changes nothing, and the next one goes to the node of the previous value again.
            const YAMLNode & target = resolve(*value, targets);
            if (&resolve(*it->second, targets) != &target)
            {
                targets[it->second] = &target;
                it->second = value;
            }
        }
        /// A rehash groups the keys anew, so every bucket is checked.
        if (result.bucket_count() != bucket_count)
        {
            for (size_t bucket = 0; bucket < result.bucket_count(); ++bucket)
                checkBucket(result, bucket);
        }
    }

    return result;
}

static void insertValues(const MatchNode & node, ResultColumns & result_columns)
{
    result_columns.ids->insert(node.id);
    result_columns.parent_ids->insert(node.parent_id);
    result_columns.reg_exps->insertData(node.reg_exp.data(), node.reg_exp.size());
    result_columns.keys->insert(Array(node.keys.begin(), node.keys.end()));
    result_columns.values->insert(Array(node.values.begin(), node.values.end()));
}

/// `node` is the node that is read, not a node that a repeated key assigned to another node.
void parseMatchList(UInt64 parent_id, UInt64 & id, const YAMLNode & node, ResultColumns & names_to_attributes, const String & key_name, const DictionaryStructure & structure, RuleReader & reader);

/// MatchNode has to be a map with structure:
/// 1. regex, indicating a regular expression
/// 2. attribute_name, indicating the attributes to set
/// 3. match (optional), indicating the nested match logic under this node
static void parseMatchNode(UInt64 parent_id, UInt64 & id, const YAMLNode & node_or_alias, ResultColumns & result, const String & key_name, const DictionaryStructure & structure, RuleReader & reader)
{
    const YAMLNode & node = resolve(node_or_alias, reader.targets);
    if (!node.isMap())
    {
        throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER, "`{}` node must be map type", kMatch);
    }
    reader.count(1, 0);

    auto match = parseYAMLMap(node, reader);

    MatchNode attributes_to_insert;

    ++id;
    attributes_to_insert.id = id;
    attributes_to_insert.parent_id = parent_id;

    if (!match.contains(key_name))
    {
        throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER, "YAML match rule must contain key {}", key_name);
    }
    for (const auto & [key, value] : match)
    {
        const YAMLNode & node_ = resolve(*value, reader.targets);
        if (key == key_name)
        {
            if (!node_.isScalar())
                throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER, "`{}` should be a String", key_name);

            reader.count(0, node_.scalar.size());
            attributes_to_insert.reg_exp.assign(node_.scalar);
        }
        else if (structure.hasAttribute(key))
        {
            attributes_to_insert.keys.push_back(key);
            String text = asString(node_);
            reader.count(0, text.size());
            attributes_to_insert.values.push_back(std::move(text));
        }
        else if (node_.isSequence())
        {
            parseMatchList(attributes_to_insert.id, id, node_, result, key_name, structure, reader);
        }
        /// unknown attributes.
    }
    insertValues(attributes_to_insert, result);
}

void parseMatchList(UInt64 parent_id, UInt64 & id, const YAMLNode & node, ResultColumns & names_to_attributes, const String & key_name, const DictionaryStructure & structure, RuleReader & reader)
{
    checkStackSize();

    if (!node.isSequence())
    {
        throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER, "Configuration must be a yaml list of match rules");
    }

    for (const auto * child_node : node.items)
    {
        parseMatchNode(parent_id, id, *child_node, names_to_attributes, key_name, structure, reader);
    }
}

static Block parseYAMLAsRegExpTree(const YAMLNode & node, const String & key_name, const DictionaryStructure & structure)
{
    ResultColumns result_cols;
    UInt64 id = 0;
    RuleReader reader(node);
    parseMatchList(0, id, node, result_cols, key_name, structure, reader);

    ColumnsWithTypeAndName columns;

    columns.push_back(ColumnWithTypeAndName(std::move(result_cols.ids), DataTypePtr(new DataTypeUInt64()), kId));
    columns.push_back(ColumnWithTypeAndName(std::move(result_cols.parent_ids), DataTypePtr(new DataTypeUInt64()), kParentId));
    columns.push_back(ColumnWithTypeAndName(std::move(result_cols.reg_exps), DataTypePtr(new DataTypeString()), kRegExp));
    columns.push_back(ColumnWithTypeAndName(std::move(result_cols.keys), DataTypePtr(new DataTypeArray(DataTypePtr(new DataTypeString()))), kKeys));
    columns.push_back(ColumnWithTypeAndName(std::move(result_cols.values), DataTypePtr(new DataTypeArray(DataTypePtr(new DataTypeString()))), kValues));

    return Block(std::move(columns));
}

YAMLRegExpTreeDictionarySource::YAMLRegExpTreeDictionarySource(
    const String & filepath_, const DictionaryStructure & dict_struct, ContextPtr context_, bool created_from_ddl)
    : filepath(filepath_), structure(dict_struct), context(context_), logger(getLogger(kYAMLRegExpTreeDictionarySource))
{
    key_name = (*structure.key)[0].name;

    if (created_from_ddl && context->getApplicationType() != Context::ApplicationType::LOCAL)
        checkDictionarySourcePathIsInsideUserFiles(filepath_, context->getUserFilesPath());
}

YAMLRegExpTreeDictionarySource::YAMLRegExpTreeDictionarySource(const YAMLRegExpTreeDictionarySource & other)
    : filepath(other.filepath)
    , key_name(other.key_name)
    , structure(other.structure)
    , context(Context::createCopy(other.context))
    , logger(other.logger)
    , last_modification(other.last_modification)
{
}

BlockIO YAMLRegExpTreeDictionarySource::loadAll()
{
    LOG_INFO(logger, "Loading regexp tree from yaml '{}'", filepath);
    last_modification = getLastModification();

    const auto document = loadYAML(filepath);

    BlockIO io;
    io.pipeline = QueryPipeline(std::make_shared<SourceFromSingleChunk>(std::make_shared<const Block>(parseYAMLAsRegExpTree(document->root(), key_name, structure))));
    return io;
}

bool YAMLRegExpTreeDictionarySource::isModified() const
{
    /**
    *   We can't count on that the mtime increases or that it has
    *   a particular relation to system time, so just check for strict
    *   equality.
    */
    return getLastModification() != last_modification;
}

String YAMLRegExpTreeDictionarySource::toString() const
{
    return fmt::format("{} with path: {}", kYAMLRegExpTree, filepath);
}

Poco::Timestamp YAMLRegExpTreeDictionarySource::getLastModification() const
{
    return FS::getModificationTimestamp(filepath);
}

}
