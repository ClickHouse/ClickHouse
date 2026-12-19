#include <Parsers/ASTFromJSON.h>
#include <Parsers/IAST.h>

#include <Core/Defines.h>

#include <algorithm>
#include <limits>
#include <variant>

/// Include ALL AST types for the factory.
#include <Parsers/ASTAsterisk.h>
#include <Parsers/ASTAlterQuery.h>
#include <Parsers/ASTAssignment.h>
#include <Parsers/ASTBackupQuery.h>
#include <Parsers/ASTCheckQuery.h>
#include <Parsers/ASTCodecDeclaration.h>
#include <Parsers/ASTCollation.h>
#include <Parsers/ASTColumnDeclaration.h>
#include <Parsers/ASTColumnsMatcher.h>
#include <Parsers/ASTColumnsTransformers.h>
#include <Parsers/ASTConstraintDeclaration.h>
#include <Parsers/ASTCreateIndexQuery.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTCreateSQLFunctionQuery.h>
#include <Parsers/ASTCreateWasmFunctionQuery.h>
#include <Parsers/ASTDataType.h>
#include <Parsers/ASTEnumDataType.h>
#include <Parsers/ASTTupleDataType.h>
#include <Parsers/ASTDeleteQuery.h>
#include <Parsers/ASTDropIndexQuery.h>
#include <Parsers/ASTDictionary.h>
#include <Parsers/ASTDictionaryAttributeDeclaration.h>
#include <Parsers/ASTDropQuery.h>
#include <Parsers/ASTExplainQuery.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTFunctionWithKeyValueArguments.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTIdentifierTypePair.h>
#include <Parsers/ASTIndexDeclaration.h>
#include <Parsers/ASTInsertQuery.h>
#include <Parsers/ASTInterpolateElement.h>
#include <Parsers/ASTKillQueryQuery.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTNameTypePair.h>
#include <Parsers/ASTOptimizeQuery.h>
#include <Parsers/ASTOrderByElement.h>
#include <Parsers/ASTPartition.h>
#include <Parsers/ASTProjectionDeclaration.h>
#include <Parsers/ASTProjectionSelectQuery.h>
#include <Parsers/ASTQualifiedAsterisk.h>
#include <Parsers/ASTQueryParameter.h>
#include <Parsers/ASTRefreshStrategy.h>
#include <Parsers/ASTRenameQuery.h>
#include <Parsers/ASTSQLSecurity.h>
#include <Parsers/ASTSampleRatio.h>
#include <Parsers/ASTSelectIntersectExceptQuery.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTShowColumnsQuery.h>
#include <Parsers/ASTShowIndexesQuery.h>
#include <Parsers/ASTShowTablesQuery.h>
#include <Parsers/ASTStatisticsDeclaration.h>
#include <Parsers/ASTStreamSettings.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTSystemQuery.h>
#include <Parsers/ASTTTLElement.h>
#include <Parsers/ASTTableOverrides.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/ASTTimeInterval.h>
#include <Parsers/ASTTransactionControl.h>
#include <Parsers/ASTUpdateQuery.h>
#include <Parsers/ASTUseQuery.h>
#include <Parsers/ASTViewTargets.h>
#include <Parsers/ASTWindowDefinition.h>
#include <Parsers/ASTWithElement.h>
#include <Parsers/Access/ASTUserNameWithHost.h>
#include <Parsers/CommonParsers.h>
#include <Parsers/Lexer.h>
#include <Parsers/ParserSetQuery.h>

#include <Common/Exception.h>
#include <Common/checkStackSize.h>

#include <base/scope_guard.h>

#include <Poco/Exception.h>
#include <Poco/JSON/JSON.h>
#include <Poco/JSON/Object.h>
#include <Poco/JSON/ParseHandler.h>
#include <Poco/JSON/Parser.h>

#include <unordered_map>
#include <functional>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int TOO_DEEP_AST;
    extern const int TOO_BIG_AST;
}

/// Thread-local limits for JSON AST deserialization depth and element count.
/// These are set by the top-level createFromJSON overload with limits,
/// and checked in the recursive createFromJSON(Object) overload.
static thread_local size_t json_deser_max_depth = 0;
static thread_local size_t json_deser_max_elements = 0;
static thread_local size_t json_deser_current_depth = 0;
static thread_local size_t json_deser_current_elements = 0;
static thread_local const Poco::JSON::Object * json_deser_parameterized_name_object = nullptr;

namespace
{

using ASTCreator = std::function<ASTPtr()>;

/// Registry: maps JSON type name -> factory function that creates an empty AST node.
/// After creation, readJSON is called on the node to populate it.
const UnorderedMapWithMemoryTracking<String, ASTCreator> & getASTFactory()
{
    static const UnorderedMapWithMemoryTracking<String, ASTCreator> factory =
    {
        /// Expression types
        {"ExpressionList", [] { return make_intrusive<ASTExpressionList>(); }},
        {"Literal", [] { return make_intrusive<ASTLiteral>(Field{}); }},
        {"Identifier", [] { return make_intrusive<ASTIdentifier>("_placeholder"); }},
        {"TableIdentifier", [] { return make_intrusive<ASTTableIdentifier>("_placeholder"); }},
        {"Function", [] { return make_intrusive<ASTFunction>(); }},
        {"Subquery", [] { return make_intrusive<ASTSubquery>(); }},
        {"QueryParameter", [] { return make_intrusive<ASTQueryParameter>("", ""); }},
        {"Asterisk", [] { return make_intrusive<ASTAsterisk>(); }},
        {"QualifiedAsterisk", [] { return make_intrusive<ASTQualifiedAsterisk>(); }},

        /// Query types
        {"SelectQuery", [] { return make_intrusive<ASTSelectQuery>(); }},
        {"SelectWithUnionQuery", [] { return make_intrusive<ASTSelectWithUnionQuery>(); }},
        {"SelectIntersectExceptQuery", [] { return make_intrusive<ASTSelectIntersectExceptQuery>(); }},
        {"ProjectionSelectQuery", [] { return make_intrusive<ASTProjectionSelectQuery>(); }},
        {"SetQuery", [] { return make_intrusive<ASTSetQuery>(); }},
        {"ExplainQuery", [] { return make_intrusive<ASTExplainQuery>(ASTExplainQuery::ParsedAST); }},
        {"WithElement", [] { return make_intrusive<ASTWithElement>(); }},

        /// Table/Join types
        {"TablesInSelectQuery", [] { return make_intrusive<ASTTablesInSelectQuery>(); }},
        {"TablesInSelectQueryElement", [] { return make_intrusive<ASTTablesInSelectQueryElement>(); }},
        {"TableExpression", [] { return make_intrusive<ASTTableExpression>(); }},
        {"TableJoin", [] { return make_intrusive<ASTTableJoin>(); }},
        {"ArrayJoin", [] { return make_intrusive<ASTArrayJoin>(); }},
        {"OrderByElement", [] { return make_intrusive<ASTOrderByElement>(); }},
        {"StorageOrderByElement", [] { return make_intrusive<ASTStorageOrderByElement>(); }},
        {"WindowDefinition", [] { return make_intrusive<ASTWindowDefinition>(); }},
        {"WindowListElement", [] { return make_intrusive<ASTWindowListElement>(); }},
        {"SampleRatio", [] { return make_intrusive<ASTSampleRatio>(); }},
        {"InterpolateElement", [] { return make_intrusive<ASTInterpolateElement>(); }},
        {"Collation", [] { return make_intrusive<ASTCollation>(); }},

        /// Column matcher/transformer types
        {"ColumnsRegexpMatcher", [] { return make_intrusive<ASTColumnsRegexpMatcher>(); }},
        {"ColumnsListMatcher", [] { return make_intrusive<ASTColumnsListMatcher>(); }},
        {"QualifiedColumnsRegexpMatcher", [] { return make_intrusive<ASTQualifiedColumnsRegexpMatcher>(); }},
        {"QualifiedColumnsListMatcher", [] { return make_intrusive<ASTQualifiedColumnsListMatcher>(); }},
        {"ColumnsTransformerList", [] { return make_intrusive<ASTColumnsTransformerList>(); }},
        {"ColumnsApplyTransformer", [] { return make_intrusive<ASTColumnsApplyTransformer>(); }},
        {"ColumnsExceptTransformer", [] { return make_intrusive<ASTColumnsExceptTransformer>(); }},
        {"ColumnsReplaceTransformer", [] { return make_intrusive<ASTColumnsReplaceTransformer>(); }},
        {"ColumnsReplaceTransformerReplacement", [] { return make_intrusive<ASTColumnsReplaceTransformer::Replacement>(); }},

        /// DDL types
        {"ColumnDeclaration", [] { return make_intrusive<ASTColumnDeclaration>(); }},
        {"CodecDeclaration", [] { return make_intrusive<ASTCodecDeclaration>(); }},
        {"IndexDeclaration", [] { return make_intrusive<ASTIndexDeclaration>(); }},
        {"ConstraintDeclaration", [] { return make_intrusive<ASTConstraintDeclaration>(); }},
        {"ProjectionDeclaration", [] { return make_intrusive<ASTProjectionDeclaration>(); }},
        {"StatisticsDeclaration", [] { return make_intrusive<ASTStatisticsDeclaration>(); }},
        {"Columns definition", [] { return make_intrusive<ASTColumns>(); }},
        {"Storage", [] { return make_intrusive<ASTStorage>(); }},
        {"CreateQuery", [] { return make_intrusive<ASTCreateQuery>(); }},
        {"CreateIndexQuery", [] { return make_intrusive<ASTCreateIndexQuery>(); }},
        {"DropIndexQuery", [] { return make_intrusive<ASTDropIndexQuery>(); }},
        {"CreateSQLFunctionQuery", [] { return make_intrusive<ASTCreateSQLFunctionQuery>(); }},
        {"CreateWasmFunctionQuery", [] { return make_intrusive<ASTCreateWasmFunctionQuery>(); }},
        {"DropQuery", [] { return make_intrusive<ASTDropQuery>(); }},
        {"InsertQuery", [] { return make_intrusive<ASTInsertQuery>(); }},
        {"AlterCommand", [] { return make_intrusive<ASTAlterCommand>(); }},
        {"AlterQuery", [] { return make_intrusive<ASTAlterQuery>(); }},
        {"RenameQuery", [] { return make_intrusive<ASTRenameQuery>(); }},
        {"NameTypePair", [] { return make_intrusive<ASTNameTypePair>(); }},
        {"DataType", [] { return make_intrusive<ASTDataType>(); }},
        {"EnumDataType", [] { return make_intrusive<ASTEnumDataType>(); }},
        {"TupleDataType", [] { return make_intrusive<ASTTupleDataType>(); }},
        {"FunctionWithKeyValueArguments", [] { return make_intrusive<ASTFunctionWithKeyValueArguments>(); }},
        {"Pair", [] { return make_intrusive<ASTPair>(); }},
        {"TTLElement", [] { return make_intrusive<ASTTTLElement>(); }},
        {"Partition", [] { return make_intrusive<ASTPartition>(); }},

        /// Dictionary types
        {"DictionaryRange", [] { return make_intrusive<ASTDictionaryRange>(); }},
        {"DictionaryLifetime", [] { return make_intrusive<ASTDictionaryLifetime>(); }},
        {"DictionaryLayout", [] { return make_intrusive<ASTDictionaryLayout>(); }},
        {"DictionarySettings", [] { return make_intrusive<ASTDictionarySettings>(); }},
        {"Dictionary", [] { return make_intrusive<ASTDictionary>(); }},
        {"DictionaryAttributeDeclaration", [] { return make_intrusive<ASTDictionaryAttributeDeclaration>(); }},

        /// System/Show/Control types
        {"SystemQuery", [] { return make_intrusive<ASTSystemQuery>(); }},
        {"ShowTablesQuery", [] { return make_intrusive<ASTShowTablesQuery>(); }},
        {"ShowColumnsQuery", [] { return make_intrusive<ASTShowColumnsQuery>(); }},
        {"ShowIndexesQuery", [] { return make_intrusive<ASTShowIndexesQuery>(); }},
        {"KillQueryQuery", [] { return make_intrusive<ASTKillQueryQuery>(); }},
        {"OptimizeQuery", [] { return make_intrusive<ASTOptimizeQuery>(); }},
        {"DeleteQuery", [] { return make_intrusive<ASTDeleteQuery>(); }},
        {"UpdateQuery", [] { return make_intrusive<ASTUpdateQuery>(); }},
        {"UseQuery", [] { return make_intrusive<ASTUseQuery>(); }},
        {"TransactionControl", [] { return make_intrusive<ASTTransactionControl>(); }},
        {"CheckTableQuery", [] { return make_intrusive<ASTCheckTableQuery>(); }},
        {"CheckAllTablesQuery", [] { return make_intrusive<ASTCheckAllTablesQuery>(); }},

        /// Misc types
        {"BackupQuery", [] { return make_intrusive<ASTBackupQuery>(); }},
        {"ViewTargets", [] { return make_intrusive<ASTViewTargets>(); }},
        {"SQLSecurity", [] { return make_intrusive<ASTSQLSecurity>(); }},
        {"UserNameWithHost", [] { return make_intrusive<ASTUserNameWithHost>(); }},
        {"UserNamesWithHost", [] { return make_intrusive<ASTUserNamesWithHost>(); }},
        {"StreamSettings", [] { return make_intrusive<ASTStreamSettings>(); }},
        {"RefreshStrategy", [] { return make_intrusive<ASTRefreshStrategy>(); }},
        {"TimeInterval", [] { return make_intrusive<ASTTimeInterval>(); }},
        {"Assignment", [] { return make_intrusive<ASTAssignment>(); }},
        {"TableOverride", [] { return make_intrusive<ASTTableOverride>(); }},
        {"TableOverrideList", [] { return make_intrusive<ASTTableOverrideList>(); }},
        {"IdentifierTypePair", [] { return make_intrusive<ASTIdentifierTypePair>(); }},
    };

    return factory;
}

}


namespace
{

/// The serialized JSON wraps every AST edge in extra brackets (a `children` array plus the
/// child object — about two bracket levels per AST level) and nests structured `Field` literals
/// further (about two more bracket levels per `Field` level, see `readFieldFromObjectImpl`).
/// So the raw-text bracket depth of a *valid* serialized AST can reach a small multiple of its
/// AST-node depth. The pre-scan below is only a stack-overflow guard for the Poco JSON parser
/// (the real AST-node and `Field` depth limits are enforced during construction), so its budget
/// must be a safe over-approximation of that multiple — otherwise lowering `max_ast_depth` would
/// reject ASTs that `checkDepth(max_ast_depth)` accepts and break the
/// `parseQueryToJSON` -> `formatQueryFromJSON` round trip. A factor of 8 leaves ample headroom
/// over the ~4x worst case.
constexpr size_t JSON_NESTING_BUDGET_PER_AST_LEVEL = 8;

}

/// Stack-safety ceiling on JSON AST deserialization nesting, applied when `max_ast_depth = 0`
/// disables the semantic AST depth check. Deserialization recurses over the JSON document
/// (`Poco::JSON::Parser`, `createFromJSON`, structured `Field` values, `Field::restoreFromDump`),
/// so an unbounded payload would exhaust the stack rather than fail with an exception. `0` therefore
/// means "no semantic AST depth limit", not "no recursion bound at all".
static constexpr size_t JSON_DESERIALIZATION_SAFETY_MAX_DEPTH = DBMS_DEFAULT_MAX_PARSER_DEPTH;

/// The depth bound actually enforced during JSON AST deserialization: the configured
/// `max_ast_depth`, or the safety ceiling above when it is disabled. Never 0.
static size_t effectiveJSONDeserializationMaxDepth()
{
    return json_deser_max_depth ? json_deser_max_depth : JSON_DESERIALIZATION_SAFETY_MAX_DEPTH;
}

namespace
{

/// JSON bracket-nesting budget for the raw pre-scan, derived from the AST depth limit.
/// Saturates instead of overflowing when `max_ast_depth` is set close to `SIZE_MAX`.
size_t jsonNestingBudget(size_t max_ast_depth)
{
    if (max_ast_depth > std::numeric_limits<size_t>::max() / JSON_NESTING_BUDGET_PER_AST_LEVEL)
        return std::numeric_limits<size_t>::max();
    return max_ast_depth * JSON_NESTING_BUDGET_PER_AST_LEVEL;
}

/// Maximum nesting depth of `{`/`[` in a raw JSON string, ignoring brackets inside string
/// literals. Used to bound recursion before handing the text to the JSON parser.
size_t computeJSONNestingDepth(const String & json)
{
    size_t depth = 0;
    size_t max_depth = 0;
    bool in_string = false;
    bool escaped = false;
    for (char c : json)
    {
        if (in_string)
        {
            if (escaped)
                escaped = false;
            else if (c == '\\')
                escaped = true;
            else if (c == '"')
                in_string = false;
            continue;
        }
        if (c == '"')
            in_string = true;
        else if (c == '{' || c == '[')
        {
            ++depth;
            max_depth = std::max(max_depth, depth);
        }
        else if ((c == '}' || c == ']') && depth > 0)
            --depth;
    }
    return max_depth;
}

/// A JSON container queued by `dismantleJSON`. It holds a `Ptr` rather than a `Poco::Dynamic::Var`,
/// because copying a `Ptr` only bumps a refcount, while copying a `Var` clones its holder.
using JSONContainer = std::variant<Poco::JSON::Object::Ptr, Poco::JSON::Array::Ptr>;
using JSONDismantleWorklist = VectorWithMemoryTracking<JSONContainer>;

/// What `dismantleJSON` needs, filled by `StackCheckingParseHandler` while parsing, so that the cleanup
/// does not allocate: `Poco::JSON::Parser::result` returns a copy of a `Poco::Dynamic::Var`, which allocates.
struct JSONDismantleState
{
    /// The root container of the document, null until the parser creates it.
    JSONContainer root;
    JSONDismantleWorklist worklist;
};

/// `Poco::JSON::Parser` descends recursively over the whole document before any AST node is built.
class StackCheckingParseHandler : public Poco::JSON::ParseHandler
{
public:
    explicit StackCheckingParseHandler(JSONDismantleState & dismantle_)
        : dismantle(dismantle_)
    {
    }

    void startObject() override
    {
        checkStackSize();
        reserveDismantleSlot();
        Poco::JSON::ParseHandler::startObject();
        /// The first container is the root. Until it is recorded, the document is this one empty container.
        if (num_containers == 1)
            dismantle.root = asVar().extract<Poco::JSON::Object::Ptr>();
    }

    void startArray() override
    {
        checkStackSize();
        reserveDismantleSlot();
        Poco::JSON::ParseHandler::startArray();
        if (num_containers == 1)
            dismantle.root = asVar().extract<Poco::JSON::Array::Ptr>();
    }

private:
    /// `dismantleJSON` runs on the exception path, so it must not allocate: reserve a slot of its
    /// worklist for each container before the container is created, so that the worklist always has
    /// room for every container of the document built so far.
    void reserveDismantleSlot()
    {
        ++num_containers;
        auto & worklist = dismantle.worklist;
        if (worklist.capacity() < num_containers)
            worklist.reserve(std::max(num_containers, 2 * worklist.capacity()));
    }

    JSONDismantleState & dismantle;
    size_t num_containers = 0;
};

/// Poco destroys a JSON document recursively, and destroying a nesting level can take more stack than
/// parsing it, so a document that `StackCheckingParseHandler` let through within half of the stack can
/// still overflow the rest of it on destruction (seen on aarch64). Empty every container iteratively
/// instead, so that each of them is destroyed with no children left.
/// `StackCheckingParseHandler` recorded the root and reserved a slot of the worklist for every container,
/// and only containers are queued, so this function does not allocate and does not throw, which matters
/// because it also runs while an exception is propagating.
void dismantleJSON(JSONDismantleState & state) noexcept
{
    auto & pending = state.worklist;
    pending.clear();
    auto push_container = [&](const Poco::Dynamic::Var & value)
    {
        if (value.type() == typeid(Poco::JSON::Object::Ptr))
        {
            if (const auto & object = value.extract<Poco::JSON::Object::Ptr>())
            {
                chassert(pending.size() < pending.capacity());
                pending.emplace_back(object);
            }
        }
        else if (value.type() == typeid(Poco::JSON::Array::Ptr))
        {
            if (const auto & array = value.extract<Poco::JSON::Array::Ptr>())
            {
                chassert(pending.size() < pending.capacity());
                pending.emplace_back(array);
            }
        }
    };

    std::visit(
        [&](auto & root)
        {
            if (root)
                pending.emplace_back(std::move(root));
        },
        state.root);
    while (!pending.empty())
    {
        JSONContainer container = std::move(pending.back());
        pending.pop_back();

        /// The child containers stay referenced from `pending`, so clearing a container never releases
        /// one of them recursively.
        if (auto * object = std::get_if<Poco::JSON::Object::Ptr>(&container))
        {
            for (const auto & [_, child] : **object)
                push_container(child);
            (*object)->clear();
        }
        else
        {
            auto & array = std::get<Poco::JSON::Array::Ptr>(container);
            for (const auto & child : *array)
                push_container(child);
            array->clear();
        }
    }
}

}

AllowParameterizedFunctionName::AllowParameterizedFunctionName(const Poco::JSON::Object * json)
    : previous(json_deser_parameterized_name_object)
{
    json_deser_parameterized_name_object = json;
}

AllowParameterizedFunctionName::~AllowParameterizedFunctionName()
{
    json_deser_parameterized_name_object = previous;
}

bool AllowParameterizedFunctionName::isAllowedFor(const Poco::JSON::Object & json)
{
    return json_deser_parameterized_name_object == &json;
}

ASTPtr IAST::createFromJSON(const String & json)
{
    /// The budget is a safe multiple of the effective depth limit (the JSON encoding adds bracket
    /// levels per AST/`Field` level), not the limit itself, so a valid serialized AST is never
    /// rejected here — the constructed AST depth is still bounded by the counter check below.
    /// The effective limit falls back to the stack-safety ceiling when `max_ast_depth = 0`, so the
    /// guard cannot be turned off by a setting.
    const size_t json_nesting_budget = jsonNestingBudget(effectiveJSONDeserializationMaxDepth());
    if (computeJSONNestingDepth(json) > json_nesting_budget)
        throw Exception(ErrorCodes::TOO_DEEP_AST,
            "JSON nesting depth exceeds the limit derived from max_ast_depth ({}) during JSON AST deserialization", json_nesting_budget);

    /// Declared before `parser`, whose handler refers to it.
    JSONDismantleState dismantle;
    Poco::JSON::Parser parser;
    parser.setHandler(new StackCheckingParseHandler(dismantle));
    /// Poco's own default bound is 1000 levels (JSON_DEFAULT_DEPTH).
    parser.setDepth(json_nesting_budget);
    /// Every exit must go through `dismantleJSON`, including the failed ones: the parse handler keeps
    /// the document built so far, whole if only trailing characters are rejected, or as deep as the
    /// stack allows if `StackCheckingParseHandler` throws, and `parser` would destroy it recursively.
    /// The handler records the root as soon as it creates it, so the root is known on every path.
    ASTPtr ast;
    try
    {
        Poco::Dynamic::Var result;
        try
        {
            result = parser.parse(json);
        }
        /// `DB::Exception` derives from `Poco::Exception`, so this clause must precede the one below.
        catch (const Exception &)
        {
            throw;
        }
        catch (const Poco::Exception & e)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Failed to parse JSON for AST deserialization: {}", e.displayText());
        }

        Poco::JSON::Object::Ptr obj;
        try
        {
            obj = result.extract<Poco::JSON::Object::Ptr>();
        }
        catch (const Poco::Exception &)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected a JSON object for AST deserialization, got a different type");
        }

        if (!obj)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected a JSON object for AST deserialization");

        ast = createFromJSON(*obj);
    }
    catch (...)
    {
        dismantleJSON(dismantle);
        throw;
    }
    dismantleJSON(dismantle);
    return ast;
}


ASTPtr IAST::createFromJSON(const Poco::JSON::Object & json)
{
    /// Check depth limit during recursive construction. When `max_ast_depth = 0` the semantic limit
    /// is disabled, but the stack-safety ceiling still applies.
    if (const size_t max_depth = effectiveJSONDeserializationMaxDepth(); json_deser_current_depth >= max_depth)
        throw Exception(ErrorCodes::TOO_DEEP_AST,
            "JSON AST deserialization exceeded maximum depth limit ({})", max_depth);

    /// The limit above counts nodes, which is not a stack budget at any value.
    checkStackSize();

    /// Check element count limit.
    if (json_deser_max_elements && json_deser_current_elements >= json_deser_max_elements)
        throw Exception(ErrorCodes::TOO_BIG_AST,
            "JSON AST deserialization exceeded maximum element count limit ({})", json_deser_max_elements);

    ++json_deser_current_depth;
    ++json_deser_current_elements;

    /// Decrement the depth counter on every exit path (including exceptions),
    /// so a failed `readJSON` does not leak depth state for subsequent calls.
    SCOPE_EXIT({ --json_deser_current_depth; });

    if (!json.has("type"))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "JSON object missing 'type' field for AST deserialization");

    String type = json.getValue<String>("type");

    const auto & factory = getASTFactory();
    auto it = factory.find(type);
    if (it == factory.end())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown AST node type in JSON: '{}'", type);

    /// Create empty instance.
    ASTPtr node = it->second();

    /// Populate from JSON via virtual dispatch.
    /// readJSON may recursively call createFromJSON for child nodes.
    node->readJSON(json);

    return node;
}


ASTPtr IAST::createFromJSON(const String & json, size_t max_depth, size_t max_elements)
{
    /// Set thread-local limits for recursive deserialization.
    json_deser_max_depth = max_depth;
    json_deser_max_elements = max_elements;
    json_deser_current_depth = 0;
    json_deser_current_elements = 0;

    try
    {
        auto result = createFromJSON(json);
        /// Reset limits after successful deserialization.
        json_deser_max_depth = 0;
        json_deser_max_elements = 0;
        return result;
    }
    catch (...)
    {
        /// Reset limits on failure too.
        json_deser_max_depth = 0;
        json_deser_max_elements = 0;
        throw;
    }
}


size_t getJSONDeserializationMaxDepth()
{
    return effectiveJSONDeserializationMaxDepth();
}

void countJSONDeserializationElement()
{
    if (json_deser_max_elements && json_deser_current_elements >= json_deser_max_elements)
        throw Exception(ErrorCodes::TOO_BIG_AST,
            "JSON AST deserialization exceeded maximum element count limit ({})", json_deser_max_elements);
    ++json_deser_current_elements;
}

size_t getJSONDeserializationRemainingElements()
{
    if (!json_deser_max_elements)
        return std::numeric_limits<size_t>::max();
    if (json_deser_current_elements >= json_deser_max_elements)
        return 0;
    return json_deser_max_elements - json_deser_current_elements;
}

bool isClickHouseJSONSetEscape(const char * begin, const char * end, size_t max_query_size, size_t max_parser_depth, size_t max_parser_backtracks)
{
    /// A valid SQL `SET` query is an escape hatch from non-ClickHouse dialects. Merely checking
    /// the leading token would hijack valid queries in those dialects, such as a PromQL metric
    /// named `set`. The shorthand form `SET name` (without a value) is not accepted: it would
    /// steal queries of other dialects such as the KQL `set notruncation`, while the escape only
    /// needs to assign settings like `dialect`.
    Tokens tokens(begin, end, max_query_size, true);
    IParser::Pos pos(tokens, static_cast<uint32_t>(max_parser_depth), static_cast<uint32_t>(max_parser_backtracks));
    ParserSetQuery parser(/*parse_only_internals_=*/ false, /*shorthand_syntax_=*/ false);
    ASTPtr ast;
    Expected expected;
    return parser.parse(pos, ast, expected) && ast->as<ASTSetQuery>();
}

}
