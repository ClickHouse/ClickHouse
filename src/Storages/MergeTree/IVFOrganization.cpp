#include <Storages/MergeTree/IVFOrganization.h>
#include <Storages/StorageTableProxy.h>

#include <Access/Common/AccessFlags.h>
#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/IAggregateFunction.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Common/scope_guard_safe.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/Arena.h>
#include <Common/AlignedBuffer.h>
#include <Columns/ColumnTuple.h>
#include <Common/typeid_cast.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/FieldVisitorToString.h>
#include <Common/Stopwatch.h>
#include <Common/CurrentThread.h>
#include <Common/ThreadPool.h>
#include <Common/ThreadStatus.h>
#include <Common/ThreadGroupSwitcher.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>
#include <Core/Field.h>
#include <Core/Settings.h>
#include <Core/QualifiedTableName.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/FunctionFactory.h>
#include <Functions/IFunction.h>
#include <IO/ReadHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/InterpreterDropQuery.h>
#include <Interpreters/executeQuery.h>
#include <QueryPipeline/BlockIO.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <Interpreters/castColumn.h>
#include <Processors/Executors/PushingPipelineExecutor.h>
#include <Processors/ISource.h>
#include <QueryPipeline/QueryPipeline.h>
#include <Poco/Util/AbstractConfiguration.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTColumnDeclaration.h>
#include <Parsers/ASTConstraintDeclaration.h>
#include <Parsers/ASTDataType.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTDropQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTOrderByElement.h>
#include <Storages/KeyDescription.h>
#include <Storages/IStorage.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/StorageProxy.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/StorageMergeTree.h>
#include <Common/SipHash.h>
#include <Common/iota.h>
#include <Access/ContextAccess.h>

#include <cmath>
#include <numeric>
#include <set>

#include <fmt/ranges.h>

#if CLICKHOUSE_CLOUD
#include <Interpreters/SharedDatabaseCatalog.h>
#endif

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int ILLEGAL_COLUMN;
    extern const int INCORRECT_DATA;
    extern const int INCORRECT_QUERY;
    extern const int LOGICAL_ERROR;
    extern const int NO_SUCH_COLUMN_IN_TABLE;
    extern const int NOT_IMPLEMENTED;
    extern const int TABLE_ALREADY_EXISTS;
    extern const int UNKNOWN_TABLE;
}

namespace
{

/// Positional arguments: ClusteredVectorMergeTree(vec, 'distance_function', dimensions, <named arguments>)
constexpr size_t ARG_VECTOR_COLUMN = 0;
constexpr size_t ARG_DISTANCE_FUNCTION = 1;
constexpr size_t ARG_DIMENSIONS = 2;
constexpr size_t NUM_POSITIONAL_ARGUMENTS = 3;

/// Named arguments
constexpr auto ARG_SAMPLES = "samples";
constexpr auto ARG_CLUSTERING = "clustering";
constexpr auto ARG_TARGET_CLUSTER_SIZE = "target_cluster_size";

/// The CHECK constraint on the length of the vectors, added at CREATE.
constexpr auto IVF_DIMENSIONS_CONSTRAINT = "_ivf_dimensions";
constexpr auto ARG_CLUSTER_ID_COLUMN = "cluster_id_column";

/// The name of the cluster id column, which the engine adds to the table, unless cluster_id_column is given.
constexpr auto DEFAULT_CLUSTER_ID_COLUMN = "cid";

/// A coarse level (level 1) is derived from the leaves at training when there are at least this many leaves.
constexpr UInt64 IVF_COARSE_LEVEL_MIN_LEAVES = 8192;

const std::set<String> ivf_distance_functions = {"L2Distance", "cosineDistance"};

/// length(vec) = dimensions, the expression of the constraint IVF_DIMENSIONS_CONSTRAINT.
ASTPtr makeIVFDimensionsCheck(const String & vector_column, UInt64 dimensions)
{
    return makeASTOperator("equals", makeASTFunction("length", make_intrusive<ASTIdentifier>(vector_column)), make_intrusive<ASTLiteral>(dimensions));
}

Field getLiteralArgument(const ASTPtr & ast, size_t position)
{
    const auto * literal = ast->as<ASTLiteral>();
    if (!literal)
        throw Exception(ErrorCodes::INCORRECT_QUERY,
            "Argument {} of ClusteredVectorMergeTree must be a literal, got {}", position + 1, ast->formatForErrorMessage());
    return literal->value;
}

String getColumnArgument(const ASTPtr & ast, size_t position)
{
    const auto * identifier = ast->as<ASTIdentifier>();
    if (!identifier || identifier->compound())
        throw Exception(ErrorCodes::INCORRECT_QUERY,
            "Argument {} of ClusteredVectorMergeTree must be a column name, got {}", position + 1, ast->formatForErrorMessage());
    return identifier->name();
}

/// samples = 'db.table' or samples = db.table
String getSamplesTable(const ASTPtr & ast)
{
    String samples_table;
    if (const auto * literal = ast->as<ASTLiteral>(); literal && literal->value.getType() == Field::Types::String)
        samples_table = literal->value.safeGet<String>();
    else if (const auto * identifier = ast->as<ASTIdentifier>())
        samples_table = identifier->name();
    else
        throw Exception(ErrorCodes::INCORRECT_QUERY,
            "Argument '{}' of ClusteredVectorMergeTree must be a table name, got {}", ARG_SAMPLES, ast->formatForErrorMessage());

    if (samples_table.empty())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Argument '{}' of ClusteredVectorMergeTree must not be empty", ARG_SAMPLES);
    return samples_table;
}

/// clustering = hierarchicalKMeans(k, ...): a call of an aggregate function with literal parameters
void getClustering(const ASTPtr & ast, String & clustering_function, Array & clustering_parameters)
{
    const auto * function = ast->as<ASTFunction>();
    if (!function || !function->arguments)
        throw Exception(ErrorCodes::INCORRECT_QUERY,
            "Argument '{}' of ClusteredVectorMergeTree must be a call of a clustering function, e.g. hierarchicalKMeans(1024), got {}",
            ARG_CLUSTERING, ast->formatForErrorMessage());

    clustering_function = function->name;
    clustering_parameters.clear();
    for (const auto & parameter : function->arguments->children)
    {
        const auto * literal = parameter->as<ASTLiteral>();
        if (!literal)
            throw Exception(ErrorCodes::INCORRECT_QUERY,
                "Parameters of clustering function {} of ClusteredVectorMergeTree must be literals, got {}",
                clustering_function, parameter->formatForErrorMessage());
        clustering_parameters.push_back(literal->value);
    }

    /// By contract, the first parameter of every clustering function is the number of clusters k.
    if (clustering_parameters.empty() || clustering_parameters[0].getType() != Field::Types::UInt64 || clustering_parameters[0].safeGet<UInt64>() == 0)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "The first parameter of clustering function {} of ClusteredVectorMergeTree (number of clusters) must be a positive integer",
            clustering_function);
}

}

IVFOrganization parseIVFOrganization(const ASTPtr & organization)
{
    const auto * function = organization ? organization->as<ASTFunction>() : nullptr;
    if (!function || function->name != "IVF")
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "The organization of a ClusteredVectorMergeTree table must be IVF(...), got {}",
            organization ? organization->formatForErrorMessage() : "nothing");

    const ASTs & children = function->arguments ? function->arguments->children : ASTs{};
    if (children.size() < NUM_POSITIONAL_ARGUMENTS)
        throw Exception(ErrorCodes::INCORRECT_QUERY,
            "ClusteredVectorMergeTree must have the arguments vector column, distance function and dimensions, followed by named "
            "arguments, e.g. ClusteredVectorMergeTree(vec, 'L2Distance', 768, samples = 'samples', clustering = hierarchicalKMeans(1024))");

    IVFOrganization result;
    result.vector_column = getColumnArgument(children[ARG_VECTOR_COLUMN], ARG_VECTOR_COLUMN);
    result.cluster_id_column = DEFAULT_CLUSTER_ID_COLUMN;

    const Field distance_function = getLiteralArgument(children[ARG_DISTANCE_FUNCTION], ARG_DISTANCE_FUNCTION);
    if (distance_function.getType() != Field::Types::String)
        throw Exception(ErrorCodes::INCORRECT_QUERY, "Second argument of ClusteredVectorMergeTree (distance function) must be of type String");

    result.distance_function = distance_function.safeGet<String>();

    if (!ivf_distance_functions.contains(result.distance_function))
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Second argument (distance function) of ClusteredVectorMergeTree is not supported. Supported distance functions are: {}",
            fmt::join(ivf_distance_functions, ", "));

    const Field dimensions = getLiteralArgument(children[ARG_DIMENSIONS], ARG_DIMENSIONS);
    if (dimensions.getType() != Field::Types::UInt64 || dimensions.safeGet<UInt64>() == 0)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Third argument of ClusteredVectorMergeTree (dimensions) must be a positive integer");
    result.dimensions = dimensions.safeGet<UInt64>();

    bool has_samples = false;
    bool has_clustering = false;
    bool has_target_cluster_size = false;
    bool has_cluster_id_column = false;
    for (size_t i = NUM_POSITIONAL_ARGUMENTS; i < children.size(); ++i)
    {
        const auto * equals = children[i]->as<ASTFunction>();
        if (!equals || equals->name != "equals" || !equals->arguments || equals->arguments->children.size() != 2
            || !equals->arguments->children[0]->as<ASTIdentifier>())
            throw Exception(ErrorCodes::INCORRECT_QUERY,
                "Arguments of ClusteredVectorMergeTree after the dimensions must be named, e.g. samples = 'samples', got {}",
                children[i]->formatForErrorMessage());

        const String key = equals->arguments->children[0]->as<ASTIdentifier &>().name();
        const ASTPtr & value = equals->arguments->children[1];

        if (key == ARG_SAMPLES)
        {
            if (has_samples)
                throw Exception(ErrorCodes::INCORRECT_QUERY, "Argument '{}' of ClusteredVectorMergeTree is specified more than once", key);
            result.samples_table = getSamplesTable(value);
            has_samples = true;
        }
        else if (key == ARG_CLUSTERING)
        {
            if (has_clustering)
                throw Exception(ErrorCodes::INCORRECT_QUERY, "Argument '{}' of ClusteredVectorMergeTree is specified more than once", key);
            getClustering(value, result.clustering_function, result.clustering_parameters);
            has_clustering = true;
        }
        else if (key == ARG_TARGET_CLUSTER_SIZE)
        {
            if (has_target_cluster_size)
                throw Exception(ErrorCodes::INCORRECT_QUERY, "Argument '{}' of ClusteredVectorMergeTree is specified more than once", key);
            const auto * literal = value->as<ASTLiteral>();
            if (!literal || literal->value.getType() != Field::Types::UInt64 || literal->value.safeGet<UInt64>() == 0)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Argument '{}' of ClusteredVectorMergeTree must be a positive integer", key);
            result.target_cluster_size = literal->value.safeGet<UInt64>();
            has_target_cluster_size = true;
        }
        else if (key == ARG_CLUSTER_ID_COLUMN)
        {
            if (has_cluster_id_column)
                throw Exception(ErrorCodes::INCORRECT_QUERY, "Argument '{}' of ClusteredVectorMergeTree is specified more than once", key);
            String name;
            if (const auto * literal = value->as<ASTLiteral>(); literal && literal->value.getType() == Field::Types::String)
                name = literal->value.safeGet<String>();
            else if (const auto * identifier = value->as<ASTIdentifier>(); identifier && !identifier->compound())
                name = identifier->name();
            if (name.empty())
                throw Exception(ErrorCodes::INCORRECT_QUERY,
                    "Argument '{}' of ClusteredVectorMergeTree must be a column name, got {}", key, value->formatForErrorMessage());
            result.cluster_id_column = name;
            has_cluster_id_column = true;
        }
        else
            throw Exception(ErrorCodes::INCORRECT_QUERY,
                "Unknown argument '{}' of ClusteredVectorMergeTree. Supported named arguments are: {}, {}, {}, {}",
                key, ARG_SAMPLES, ARG_CLUSTERING, ARG_TARGET_CLUSTER_SIZE, ARG_CLUSTER_ID_COLUMN);
    }

    if (!has_samples)
        throw Exception(ErrorCodes::INCORRECT_QUERY, "ClusteredVectorMergeTree requires argument '{}'", ARG_SAMPLES);
    if (!has_clustering)
        throw Exception(ErrorCodes::INCORRECT_QUERY, "ClusteredVectorMergeTree requires argument '{}'", ARG_CLUSTERING);
    if (result.vector_column == result.cluster_id_column)
        throw Exception(ErrorCodes::INCORRECT_QUERY, "The vector column and the cluster id column of ClusteredVectorMergeTree must differ");

    return result;
}

namespace
{

/// An unqualified samples table name refers to the database of the table.
QualifiedTableName resolveSamplesTable(const IVFOrganization & arguments, const String & current_database)
{
    auto samples_table = QualifiedTableName::parseFromString(arguments.samples_table);
    if (samples_table.database.empty())
        samples_table.database = current_database;
    return samples_table;
}

}

bool isIVFOrganizedCreateQuery(const ASTCreateQuery & create)
{
    return create.storage && create.storage->engine && create.storage->engine->name == "ClusteredVectorMergeTree";
}

namespace
{

/// The vector column is Array(Float32|Float64|BFloat16).
void checkVectorColumnType(const String & vector_column, const DataTypePtr & type)
{
    const auto * vector_array = typeid_cast<const DataTypeArray *>(type.get());
    if (!vector_array || (!WhichDataType(vector_array->getNestedType()).isNativeFloat() && !WhichDataType(vector_array->getNestedType()).isBFloat16()))
        throw Exception(ErrorCodes::ILLEGAL_COLUMN,
            "Vector column {} of ClusteredVectorMergeTree must be of type Array(Float32|Float64|BFloat16), got {}",
            backQuoteIfNeed(vector_column), type->getName());
}

bool referencesColumn(const IAST & ast, const String & column_name)
{
    if (const auto * identifier = ast.as<ASTIdentifier>(); identifier && identifier->shortName() == column_name)
        return true;
    for (const auto & child : ast.children)
        if (child && referencesColumn(*child, column_name))
            return true;
    return false;
}

/// key becomes (column, <elements of key>); a missing key becomes column.
ASTPtr prependColumnToKey(const String & column_name, const IAST * key, const char * clause)
{
    ASTs elements;
    if (key)
    {
        if (referencesColumn(*key, column_name))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The {} of a ClusteredVectorMergeTree table must not contain the cluster id column {}: the engine puts it first",
                clause, backQuoteIfNeed(column_name));
        if (const auto * function = key->as<ASTFunction>(); function && function->name == "tuple" && function->arguments)
            elements = function->arguments->children;
        else
            elements.push_back(key->clone());
    }
    ASTPtr column = make_intrusive<ASTIdentifier>(column_name);
    /// With a descending key column (allow_experimental_reverse_key), every element of the key has a direction: the cluster id
    /// column is ascending.
    if (std::ranges::any_of(elements, [](const ASTPtr & element) { return element->as<ASTStorageOrderByElement>(); }))
    {
        auto ascending = make_intrusive<ASTStorageOrderByElement>();
        ascending->direction = 1;
        ascending->children.push_back(column);
        column = ascending;
    }
    if (elements.empty())
        return column;
    /// An operator, like a tuple written in parentheses: formatted as (column, ...).
    auto tuple = makeASTOperator("tuple", column);
    for (const auto & element : elements)
        tuple->arguments->children.push_back(element);
    return tuple;
}

}

void addIVFClusterIdColumn(ASTCreateQuery & create)
{
    /// Without a column list (e.g. CREATE TABLE ... AS other_table) there is nothing to add to; such queries are rejected later.
    if (!isIVFOrganizedCreateQuery(create) || !create.columns_list || !create.columns_list->columns)
        return;

    auto & storage = *create.storage;
    auto organization = makeASTFunction("IVF");
    if (storage.engine->arguments)
        organization->arguments->children = storage.engine->arguments->children;
    const IVFOrganization arguments = parseIVFOrganization(organization);
    const String & cluster_id_column = arguments.cluster_id_column;

    /// The added column's expression reads the vector column, so the vector column is checked first: otherwise the analysis of
    /// that expression would report a less clear error.
    const ASTColumnDeclaration * vector_declaration = nullptr;
    for (const auto & column : create.columns_list->columns->children)
    {
        const auto & declaration = column->as<ASTColumnDeclaration &>();
        if (declaration.name == cluster_id_column)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Column {} is added by the ClusteredVectorMergeTree engine, it must not be declared. "
                "Use the argument '{}' to give the cluster id column another name",
                backQuoteIfNeed(cluster_id_column), ARG_CLUSTER_ID_COLUMN);
        if (declaration.name == arguments.vector_column)
            vector_declaration = &declaration;
    }
    if (create.columns_list->constraints)
        for (const auto & constraint : create.columns_list->constraints->children)
            if (constraint->as<ASTConstraintDeclaration &>().name == IVF_DIMENSIONS_CONSTRAINT)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Constraint {} is added by the ClusteredVectorMergeTree engine, it must not be declared",
                    backQuoteIfNeed(IVF_DIMENSIONS_CONSTRAINT));
    if (!vector_declaration)
        throw Exception(ErrorCodes::NO_SUCH_COLUMN_IN_TABLE,
            "Vector column {} of ClusteredVectorMergeTree is not a column of the table", backQuoteIfNeed(arguments.vector_column));
    if (const auto type = vector_declaration->getType())
        checkVectorColumnType(arguments.vector_column, DataTypeFactory::instance().get(type));

    /// cid UInt64 MATERIALIZED __ivfAssign(vec, 'table'). The reference to the table is replaced by its UUID when the table is
    /// created (see rewriteIVFSelfReferences). Precomputed cluster ids can be inserted with the setting
    /// insert_allow_materialized_columns.
    auto declaration = make_intrusive<ASTColumnDeclaration>();
    declaration->name = cluster_id_column;
    declaration->setType(makeASTDataType("UInt64"));
    declaration->default_specifier = ColumnDefaultSpecifier::Materialized;
    declaration->setDefaultExpression(makeASTFunction("__ivfAssign",
        make_intrusive<ASTIdentifier>(arguments.vector_column), make_intrusive<ASTLiteral>(create.getTable())));
    create.columns_list->columns->children.push_back(declaration);

    /// CONSTRAINT _ivf_dimensions CHECK length(vec) = dimensions. __ivfAssign rejects vectors of another length, but precomputed
    /// cluster ids bypass it.
    auto constraint = make_intrusive<ASTConstraintDeclaration>();
    constraint->name = IVF_DIMENSIONS_CONSTRAINT;
    constraint->type = ASTConstraintDeclaration::Type::CHECK;
    constraint->set(constraint->expr, makeIVFDimensionsCheck(arguments.vector_column, arguments.dimensions));
    if (!create.columns_list->constraints)
        create.columns_list->set(create.columns_list->constraints, make_intrusive<ASTExpressionList>());
    create.columns_list->constraints->children.push_back(constraint);

    /// The clusters are ranges of the primary key.
    auto order_by = prependColumnToKey(cluster_id_column, storage.order_by, "ORDER BY");
    storage.reset(storage.order_by);
    storage.set(storage.order_by, order_by);
    if (storage.primary_key)
    {
        auto primary_key = prependColumnToKey(cluster_id_column, storage.primary_key, "PRIMARY KEY");
        storage.reset(storage.primary_key);
        storage.set(storage.primary_key, primary_key);
    }
    storage.normalizeChildrenOrder();
}

namespace
{

/// Contract of clustering functions: the result is either the leaf centroids, Array(Array(Float32)), or the tree of centroids,
/// Array(Tuple(vec Array(Float32), level UInt8, cid UInt32, parent UInt32)) with named elements in any order.
struct IVFClusteringResult
{
    bool is_tree = false;
};

IVFClusteringResult checkClusteringResultType(const DataTypePtr & type, const String & clustering_function)
{
    const auto float32 = make_intrusive<DataTypeFloat32>();
    const auto vector = make_intrusive<DataTypeArray>(float32);
    auto throw_unexpected = [&]
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Clustering function {} of ClusteredVectorMergeTree must return Array(Array(Float32)) or "
            "Array(Tuple(vec Array(Float32), level UInt8, cid UInt32, parent UInt32)), but returns {}",
            clustering_function, type->getName());
    };

    const auto * array = typeid_cast<const DataTypeArray *>(type.get());
    if (!array)
        throw_unexpected();
    if (array->getNestedType()->equals(*vector))
        return {};

    const auto * tuple = typeid_cast<const DataTypeTuple *>(array->getNestedType().get());
    if (!tuple || !tuple->hasExplicitNames())
        throw_unexpected();

    const std::map<String, DataTypePtr> expected_elements = {
        {"vec", vector}, {"level", make_intrusive<DataTypeUInt8>()}, {"cid", make_intrusive<DataTypeUInt32>()},
        {"parent", make_intrusive<DataTypeUInt32>()}};
    IVFClusteringResult result{.is_tree = true};
    std::set<String> seen;
    for (size_t i = 0; i < tuple->getElements().size(); ++i)
    {
        const String & name = tuple->getElementNames()[i];
        const auto expected = expected_elements.find(name);
        if (expected == expected_elements.end() || !expected->second->equals(*tuple->getElements()[i]) || !seen.insert(name).second)
            throw_unexpected();
    }
    if (seen.size() != expected_elements.size())
        throw_unexpected();
    return result;
}

/// Instantiates the clustering function of the organization on the vector column of its samples table. This runs the function's own
/// validation of its parameters and of the argument type, so the organization does not need to know the specifics of each algorithm.
std::pair<StoragePtr, AggregateFunctionPtr> getClusteringFunction(
    const IVFOrganization & arguments, const QualifiedTableName & samples_table, ContextPtr context)
{
    auto samples_storage = DatabaseCatalog::instance().tryGetTable(StorageID(samples_table.database, samples_table.table), context);
    if (!samples_storage)
        throw Exception(ErrorCodes::UNKNOWN_TABLE,
            "Samples table {} of ClusteredVectorMergeTree does not exist", samples_table.getFullName());
    /// A table of a database with lazy_load_tables is a stand-in until it is loaded, which knows neither its number of rows nor all of
    /// its metadata. The samples are read by training anyway.
    if (const auto stand_in = std::dynamic_pointer_cast<StorageTableProxy>(samples_storage))
        samples_storage = stand_in->getNested();

    /// The samples table must have a vector column with the same name as the vector column of the table.
    const String & vector_column = arguments.vector_column;
    const auto samples_metadata = samples_storage->getInMemoryMetadataPtr(context, /*bypass_metadata_cache=*/ false);
    const auto samples_vector = samples_metadata->getColumns().tryGetPhysical(vector_column);
    if (!samples_vector)
        throw Exception(ErrorCodes::NO_SUCH_COLUMN_IN_TABLE,
            "Samples table {} of ClusteredVectorMergeTree has no column {}", samples_table.getFullName(), backQuoteIfNeed(vector_column));

    AggregateFunctionProperties properties;
    auto aggregate_function = AggregateFunctionFactory::instance().get(
        arguments.clustering_function, NullsAction::EMPTY, {samples_vector->type}, arguments.clustering_parameters, properties);
    return {samples_storage, aggregate_function};
}

}

namespace
{

/// Whether the expression of the cluster id column is the one the engine generates: __ivfAssign over the vector column with this
/// table, by its name or by its UUID (rewriteIVFSelfReferences replaces the first by the second).
bool isIVFClusterIdExpression(const ASTPtr & expression, const String & vector_column, const StorageID & table_id)
{
    const auto * function = expression ? expression->as<ASTFunction>() : nullptr;
    if (!function || function->name != "__ivfAssign" || !function->arguments || function->arguments->children.size() != 2)
        return false;
    const auto * vector = function->arguments->children[0]->as<ASTIdentifier>();
    const auto * literal = function->arguments->children[1]->as<ASTLiteral>();
    if (!vector || vector->name() != vector_column || !literal || literal->value.getType() != Field::Types::String)
        return false;
    const String & reference = literal->value.safeGet<String>();
    if (table_id.uuid != UUIDHelpers::Nil && reference == toString(table_id.uuid))
        return true;
    const auto name = QualifiedTableName::tryParseFromString(reference);
    return name && name->table == table_id.getTableName() && (name->database.empty() || name->database == table_id.getDatabaseName());
}

}

void checkIVFOrganizationForTable(
    const StorageInMemoryMetadata & metadata,
    const KeyDescription & primary_key,
    bool check_samples_table,
    bool check_cluster_id_expression,
    const StorageID & table_id,
    ContextPtr context)
{
    const String & current_database = table_id.getDatabaseName();
    const IVFOrganization arguments = parseIVFOrganization(metadata.ivf_organization);

    /// The vector column is Array(Float32|Float64|BFloat16).
    const auto vector_column = metadata.getColumns().tryGetPhysical(arguments.vector_column);
    if (!vector_column)
        throw Exception(ErrorCodes::NO_SUCH_COLUMN_IN_TABLE,
            "Vector column {} of ClusteredVectorMergeTree is not a column of the table", backQuoteIfNeed(arguments.vector_column));
    checkVectorColumnType(arguments.vector_column, vector_column->type);

    /// The cluster id column is UInt64.
    const auto cluster_id_column = metadata.getColumns().tryGetPhysical(arguments.cluster_id_column);
    if (!cluster_id_column)
        throw Exception(ErrorCodes::NO_SUCH_COLUMN_IN_TABLE,
            "Cluster id column {} of ClusteredVectorMergeTree is not a column of the table", backQuoteIfNeed(arguments.cluster_id_column));
    if (!WhichDataType(cluster_id_column->type).isUInt64())
        throw Exception(ErrorCodes::ILLEGAL_COLUMN,
            "Cluster id column {} of ClusteredVectorMergeTree must be of type UInt64, got {}",
            backQuoteIfNeed(arguments.cluster_id_column), cluster_id_column->type->getName());

    /// The search prunes by the clusters of the centroids table, so the cluster id must be assigned with them. Checked when the
    /// definition changes (CREATE, ALTER), not when a stored definition is loaded.
    if (check_cluster_id_expression)
    {
        /// The cluster id is computed when a row is inserted, and a mutation of the vector column is refused because the cluster id
        /// column is a key column. A default expression (rewritten by MATERIALIZE COLUMN) or a TTL of the vector column, and a
        /// GROUP BY TTL (which sets columns), would change vectors without their cluster ids, and searches would miss these rows.
        if (metadata.getColumns().getDefault(arguments.vector_column))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Vector column {} of ClusteredVectorMergeTree can not have a default expression", backQuoteIfNeed(arguments.vector_column));
        if (metadata.getColumnTTLs().contains(arguments.vector_column))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Vector column {} of ClusteredVectorMergeTree can not have a TTL", backQuoteIfNeed(arguments.vector_column));
        if (metadata.hasAnyGroupByTTL())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "GROUP BY TTL is not supported for ClusteredVectorMergeTree tables");

        /// Precomputed cluster ids bypass the check of the vector length in __ivfAssign, so the constraint must stay.
        const auto expected_check_hash = makeIVFDimensionsCheck(arguments.vector_column, arguments.dimensions)->getTreeHash(/*ignore_aliases=*/ true);
        const auto & constraints = metadata.getConstraints().getConstraints();
        if (std::none_of(constraints.begin(), constraints.end(), [&](const ASTPtr & constraint)
            {
                const auto & declaration = constraint->as<const ASTConstraintDeclaration &>();
                return declaration.name == IVF_DIMENSIONS_CONSTRAINT && declaration.type == ASTConstraintDeclaration::Type::CHECK
                    && declaration.expr && declaration.expr->getTreeHash(/*ignore_aliases=*/ true) == expected_check_hash;
            }))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Constraint {} of ClusteredVectorMergeTree can not be dropped or changed", backQuoteIfNeed(IVF_DIMENSIONS_CONSTRAINT));

        const auto cluster_id_default = metadata.getColumns().getDefault(arguments.cluster_id_column);
        if (!cluster_id_default || cluster_id_default->kind != ColumnDefaultKind::Materialized
            || !isIVFClusterIdExpression(cluster_id_default->expression, arguments.vector_column, table_id))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Cluster id column {} of ClusteredVectorMergeTree must be MATERIALIZED __ivfAssign({}, '<this table>'), other expressions "
                "are not supported", backQuoteIfNeed(arguments.cluster_id_column), backQuoteIfNeed(arguments.vector_column));
    }

    /// cid IN (...) prunes only through the primary index.
    const auto & primary_key_columns = primary_key.column_names;
    if (std::find(primary_key_columns.begin(), primary_key_columns.end(), arguments.cluster_id_column) == primary_key_columns.end())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Cluster id column {} of ClusteredVectorMergeTree must be a column of the primary key", backQuoteIfNeed(arguments.cluster_id_column));

    if (check_samples_table)
    {
        const auto samples_table = resolveSamplesTable(arguments, current_database);

        const auto [samples_storage, aggregate_function] = getClusteringFunction(arguments, samples_table, context);
        checkClusteringResultType(aggregate_function->getResultType(), arguments.clustering_function);

        /// The samples must be a table which stores its rows (e.g. not a view).
        if (!samples_storage->totalRows(context))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Cannot determine the number of rows of samples table {} of ClusteredVectorMergeTree", samples_table.getFullName());

        /// Too few samples for k centroids are found by training, which reads the samples with the row policies of the user and
        /// checks the number of centroids. The number of rows of the storage is not compared with k here: it would disclose the rows
        /// hidden by a row policy.
    }
}

namespace
{

String getInnerObjectName(const String & kind, const StorageID & table_id)
{
    return fmt::format("_{}_{}", kind, toString(table_id.uuid));
}

void dropInnerObject(const StorageID & inner_id, ContextPtr context, bool sync)
{
    if (!DatabaseCatalog::instance().tryGetTable(inner_id, context))
        return;

    auto drop_query = make_intrusive<ASTDropQuery>();
    drop_query->setDatabase(inner_id.getDatabaseName());
    drop_query->setTable(inner_id.getTableName());
    drop_query->kind = ASTDropQuery::Kind::Drop;
    drop_query->if_exists = true;
    drop_query->sync = sync;

    /// The centroids table is dropped together with the table even if the user has no grants on it, as the inner table of a
    /// materialized view.
    auto drop_context = Context::createCopy(context->getGlobalContext());
    drop_context->setSettings(context->getSettingsRef());
    /// A synchronous drop waits until the table is no longer used: the query must stay cancellable meanwhile.
    drop_context->setProcessListElement(context->getProcessListElementSafe());
    drop_context->setSetting("database_atomic_wait_for_drop_and_detach_synchronously", false);
    /// The size guard was enforced on the table, which is already dropped: the centroids table is part of it.
    drop_context->setSetting("max_table_size_to_drop", Field(UInt64{0}));
    drop_context->setSetting("max_partition_size_to_drop", Field(UInt64{0}));

    /// The table depends on the centroids table (see getLoadingDependenciesFromCreateQuery); the dependency only protects it from
    /// being dropped on its own and must not stop dropping it with the table.
    drop_context->setSetting("check_table_dependencies", false);
    drop_context->setSetting("check_referential_table_dependencies", false);
    drop_context->setDDLOrOnClusterInternal(true);

    ASTPtr ast = drop_query;
    InterpreterDropQuery(ast, drop_context).execute();
}

void executeInternalQuery(const String & query, ContextPtr context)
{
    auto query_context = Context::createCopy(context);
    query_context->makeQueryContext();
    query_context->setCurrentQueryId({});
    /// The thread runs the query in a thread group of its query context, since parts of the execution find the query
    /// context through the thread (e.g. runtime filters of joins).
    auto thread_group = ThreadGroup::createForQuery(query_context);
    ThreadGroupSwitcher switcher(thread_group, ThreadName::BACKGROUND_QUERY, /*allow_existing_group=*/ true);
    auto io = executeQuery(query, query_context, QueryFlags{.internal = true}).second;
    executeTrivialBlockIO(io, query_context);
}

/// Runs select_query with select_context and returns its whole result as one block. With use_current_thread_group, the query runs
/// in the thread group of the current thread, so that its memory and progress belong to the query of that thread.
Block executeInternalSelect(const String & select_query, ContextPtr select_context, bool use_current_thread_group)
{
    auto query_context = Context::createCopy(select_context);
    query_context->makeQueryContext();
    query_context->setCurrentQueryId({});
    /// The rows go to a table: a part of the result must not be written as if training had completed.
    removeResultSettingsForIVFInternalQuery(query_context);

    std::optional<ThreadGroupSwitcher> switcher;
    if (!use_current_thread_group)
        switcher.emplace(ThreadGroup::createForQuery(query_context), ThreadName::BACKGROUND_QUERY, /*allow_existing_group=*/ true);
    auto io = executeQuery(select_query, query_context, QueryFlags{.internal = true}).second;
    Blocks blocks;
    try
    {
        PullingPipelineExecutor executor(io.pipeline);
        Block block;
        while (executor.pull(block))
        {
            if (block.rows() == 0)
                continue;
            /// Parts of one table can store a column sparse or not, and concatenateBlocks needs one representation.
            removeSpecialColumnRepresentations(block);
            blocks.push_back(std::move(block));
        }
    }
    catch (...)
    {
        io.onException();
        throw;
    }
    io.onFinish();
    return blocks.empty() ? Block{} : concatenateBlocks(blocks);
}

/// Inserts block with insert_query (an INSERT without data) and insert_context. The columns of block are converted to the types of
/// the inserted columns, by position. Returns the number of inserted rows.
UInt64 executeInternalInsert(const String & insert_query, ContextPtr insert_context, Block block)
{
    auto query_context = Context::createCopy(insert_context);
    query_context->makeQueryContext();
    query_context->setCurrentQueryId({});
    auto io = executeQuery(insert_query, query_context, QueryFlags{.internal = true}).second;
    const UInt64 rows = block.rows();
    try
    {
        PushingPipelineExecutor executor(io.pipeline);
        executor.start();
        const Block header = executor.getHeader();
        if (block.columns() != header.columns())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Internal INSERT expects {} columns, got {}", header.columns(), block.columns());
        Block converted;
        for (size_t i = 0; i < header.columns(); ++i)
        {
            const auto & target = header.getByPosition(i);
            converted.insert({castColumn(block.getByPosition(i), target.type), target.type, target.name});
        }
        executor.push(std::move(converted));
        executor.finish();
    }
    catch (...)
    {
        io.onException();
        throw;
    }
    io.onFinish();
    return rows;
}

}

StorageID getIVFCentroidsTableID(const StorageID & table_id)
{
    return StorageID(table_id.getDatabaseName(), getInnerObjectName("ivf_quantizer", table_id));
}

bool isSharedCatalogReplay([[maybe_unused]] const ContextPtr & context)
{
#if CLICKHOUSE_CLOUD
    return context->getClientInfo().is_shared_catalog_internal && !SharedDatabaseCatalog::isInitialQuery(context);
#else
    return false;
#endif
}

void createIVFInnerObjects(const StorageID & table_id, const StorageInMemoryMetadata & metadata, ContextPtr context)
{
    if (!metadata.hasIVFOrganization() || isSharedCatalogReplay(context))
        return;

    /// The internal objects are named after the table UUID, so that they survive RENAME of the table.
    if (table_id.uuid == UUIDHelpers::Nil)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "ClusteredVectorMergeTree is only supported in databases with table UUIDs (e.g. Atomic)");

    /// Like the inner table of a materialized view, the centroids table belongs to the table: it is created without checking
    /// the grants of the user on it, and is used through the grants on the table.
    auto internal_context = Context::createCopy(context->getGlobalContext());
    internal_context->applySettingsChanges(context->getSettingsRef().changes());

    const IVFOrganization arguments = parseIVFOrganization(metadata.ivf_organization);
    const StorageID centroids_table_id = getIVFCentroidsTableID(table_id);

    /// The training reads the samples as the user who creates the table (see runIVFTraining), who must be allowed to read the
    /// samples it uses.
    const auto samples_table = resolveSamplesTable(arguments, table_id.getDatabaseName());
    context->checkAccess(AccessType::SELECT, samples_table.database, samples_table.table, arguments.vector_column);

    /// One partition per level. Centroids are wide, hence the small granularity.
    try
    {
        executeInternalQuery(fmt::format(
            "CREATE TABLE {} "
            "(level UInt8, cid UInt64, cid_end UInt64, parent UInt64, vec Array(Float32), active Bool, "
            "generation UInt32, generation_size UInt32, split_from UInt64, created_at DateTime DEFAULT now()) "
            "ENGINE = MergeTree PARTITION BY level ORDER BY (level, cid) SETTINGS index_granularity = 256",
            centroids_table_id.getFullTableName()), internal_context);
    }
    catch (...)
    {
        /// The query can fail after it added the table to the database. A table which already existed is not this one's (e.g. of
        /// a table with the same UUID) and is kept.
        if (getCurrentExceptionCode() != ErrorCodes::TABLE_ALREADY_EXISTS)
        {
            try
            {
                dropIVFInnerObjects(table_id, context, /*sync=*/ false);
            }
            catch (...)
            {
                tryLogCurrentException(getLogger("IVFCreate"), "Failed to drop the centroids table after a failed CREATE");
            }
        }
        throw;
    }
}

void dropIVFInnerObjects(const StorageID & table_id, ContextPtr context, bool sync)
{
    if (table_id.uuid == UUIDHelpers::Nil || isSharedCatalogReplay(context))
        return;

    /// Like the inner table of a materialized view: no DDL guards (they must be taken in name order), and synchronous as the drop of
    /// the table (only the query waits, not a background drop task).
    dropInnerObject(getIVFCentroidsTableID(table_id), context, sync);
}

namespace
{

/// A centroid of the result of the clustering function, with the level, id and parent (an id at level + 1, 0 = none) that it has
/// there. Plain centroids are leaves numbered from 1 in their order.
struct IVFTrainedCentroid
{
    UInt8 level = 0;
    UInt64 id = 0;
    UInt64 parent = 0;
};

/// The centroids of a training, before they get the cluster ids of the table: one row of vectors per node.
struct IVFTrainedCentroids
{
    VectorWithMemoryTracking<IVFTrainedCentroid> nodes;
    ColumnPtr vectors;
};

/// Reads the result of the clustering function (one row, see checkClusteringResultType).
IVFTrainedCentroids readClusteringResult(const ColumnWithTypeAndName & result)
{
    if (result.column->size() != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The clustering function returned {} rows instead of one", result.column->size());
    const auto full = result.column->convertToFullColumnIfConst();
    const auto & array = assert_cast<const ColumnArray &>(*full);
    const auto & array_type = assert_cast<const DataTypeArray &>(*result.type);

    IVFTrainedCentroids centroids;
    const size_t size = array.getData().size();
    centroids.nodes.resize(size);
    const auto * tuple_type = typeid_cast<const DataTypeTuple *>(array_type.getNestedType().get());
    if (!tuple_type)
    {
        centroids.vectors = array.getDataPtr();
        for (size_t i = 0; i < size; ++i)
            centroids.nodes[i].id = i + 1;
        return centroids;
    }

    const auto & tuple = assert_cast<const ColumnTuple &>(array.getData());
    auto element = [&](const String & name) -> const IColumn & { return tuple.getColumn(tuple_type->getPositionByName(name)); };
    const auto & levels = assert_cast<const ColumnUInt8 &>(element("level")).getData();
    const auto & ids = assert_cast<const ColumnUInt32 &>(element("cid")).getData();
    const auto & parents = assert_cast<const ColumnUInt32 &>(element("parent")).getData();
    centroids.vectors = tuple.getColumnPtr(tuple_type->getPositionByName("vec"));
    for (size_t i = 0; i < size; ++i)
        centroids.nodes[i] = {.level = levels[i], .id = ids[i], .parent = parents[i]};
    return centroids;
}

/// Checks the trained centroids as a whole before anything is written, so the table keeps reading all rows instead of using wrong
/// centroids: num_clusters leaves (level 0), the declared dimensions, unique non-zero ids per level, a parent one level up for every
/// centroid below the top level, and a level 1 in a tree with the coarse level.
void checkTrainedCentroids(const IVFTrainedCentroids & centroids, UInt64 dimensions, UInt64 num_clusters, bool require_level_1)
{
    const auto & vectors = assert_cast<const ColumnArray &>(*centroids.vectors);

    /// The centroids are compared with vectors in Float32 (see assignCentroid.cpp), where a sum of squares must stay finite: a
    /// centroid out of this range would fail every insert into the table rather than its CREATE.
    const Float32 limit = static_cast<Float32>(
        std::sqrt(static_cast<double>(std::numeric_limits<Float32>::max()) / (4.0 * static_cast<double>(dimensions))));
    for (const Float32 value : assert_cast<const ColumnFloat32 &>(vectors.getData()).getData())
        if (!std::isfinite(value) || std::abs(value) > limit)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "The clustering function must return centroids with finite coordinates of magnitude at most {}, got {}", limit, value);

    UInt8 top = 0;
    size_t num_leaves = 0;
    SetWithMemoryTracking<std::pair<UInt8, UInt64>> keys;
    for (size_t i = 0; i < centroids.nodes.size(); ++i)
    {
        const auto & node = centroids.nodes[i];
        const UInt64 size = vectors.getSize(i);
        if (size != dimensions)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The clustering function must return centroids with {} dimensions, got {} for centroid {} at level {}",
                dimensions, size, node.id, static_cast<UInt32>(node.level));
        if (node.id == 0 || node.level == 255 || !keys.emplace(node.level, node.id).second)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The clustering function must return unique non-zero centroid ids per level and levels below 255, got centroid {} at level {}",
                node.id, static_cast<UInt32>(node.level));
        top = std::max(top, node.level);
        num_leaves += node.level == 0;
    }
    if (num_leaves != num_clusters)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The clustering function must return {} centroids at level 0, got {}", num_clusters, num_leaves);
    for (const auto & node : centroids.nodes)
    {
        const bool has_parent = node.level < top ? keys.contains({node.level + 1, node.parent}) : node.parent == 0;
        if (!has_parent)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The clustering function must return a parent one level up for each centroid below the top level, and parent 0 at the "
                "top level, got parent {} for centroid {} at level {}", node.parent, node.id, static_cast<UInt32>(node.level));
    }
    if (require_level_1 && top == 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The clustering function must return a level 1 in a tree of {} or more centroids at level 0", IVF_COARSE_LEVEL_MIN_LEAVES);
}

/// For cosine distance the centroids are normalized, because rows are assigned by L2 distance, which agrees with cosine distance only
/// for unit vectors.
void normalizeTrainedCentroids(IVFTrainedCentroids & centroids)
{
    auto vectors = IColumn::mutate(std::move(centroids.vectors));
    auto & array = assert_cast<ColumnArray &>(*vectors);
    auto & values = assert_cast<ColumnFloat32 &>(array.getData()).getData();
    for (size_t i = 0; i < array.size(); ++i)
    {
        const size_t begin = array.getOffset(i);
        const size_t end = begin + array.getSize(i);
        Float64 norm = 0;
        for (size_t j = begin; j < end; ++j)
            norm += static_cast<Float64>(values[j]) * static_cast<Float64>(values[j]);
        norm = std::sqrt(norm);
        if (norm == 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The clustering function must not return a zero vector for cosine distance, got one for centroid {} at level {}",
                centroids.nodes[i].id, static_cast<UInt32>(centroids.nodes[i].level));
        for (size_t j = begin; j < end; ++j)
            values[j] = static_cast<Float32>(static_cast<Float64>(values[j]) / norm);
    }
    centroids.vectors = std::move(vectors);
}

/// Returns the position of the nearest of the centroids in candidates for each vector of vectors (both Array(Float32)), with
/// assignCentroid.
ColumnPtr assignNearest(const ColumnPtr & vectors, const ColumnPtr & candidates, ContextPtr context)
{
    const auto vector_type = make_intrusive<DataTypeArray>(make_intrusive<DataTypeFloat32>());
    auto candidates_offsets = ColumnArray::ColumnOffsets::create(1, candidates->size());
    ColumnWithTypeAndName candidates_argument{
        ColumnConst::create(ColumnArray::create(candidates, std::move(candidates_offsets)), vectors->size()),
        make_intrusive<DataTypeArray>(vector_type), "centroids"};
    ColumnsWithTypeAndName arguments{{vectors, vector_type, "vec"}, std::move(candidates_argument)};
    const auto function = FunctionFactory::instance().get("assignCentroid", context)->build(arguments);
    return function->execute(arguments, function->getResultType(), vectors->size(), /*dry_run=*/ false);
}

/// With many leaves, a coarse level is derived from them, so that a vector is compared with the coarse centroids and then only with
/// the leaves under the nearest ones (see __ivfAssign): about the square root of their number of coarse centroids, trained with
/// hierarchicalKMeans over the leaves, as level 1. Every leaf gets its nearest coarse centroid as parent; the clusters split from a
/// leaf later inherit its parent.
void deriveCoarseLevel(IVFTrainedCentroids & centroids, bool cosine, UInt64 seed, ContextPtr context)
{
    const UInt64 num_leaves = centroids.nodes.size();
    const UInt64 num_coarse = static_cast<UInt64>(std::llround(std::sqrt(static_cast<double>(num_leaves))));
    const auto vector_type = make_intrusive<DataTypeArray>(make_intrusive<DataTypeFloat32>());
    AggregateFunctionProperties properties;
    const auto kmeans = AggregateFunctionFactory::instance().get("hierarchicalKMeans", NullsAction::EMPTY, {vector_type},
        Array{num_coarse, UInt64(16), UInt64(20), num_leaves, seed, UInt64(cosine)}, properties);

    auto coarse_result = kmeans->getResultType()->createColumn();
    {
        Arena arena;
        AlignedBuffer state(kmeans->sizeOfData(), kmeans->alignOfData());
        kmeans->create(state.data());
        SCOPE_EXIT_MEMORY_SAFE(kmeans->destroy(state.data()));
        const IColumn * columns[] = {centroids.vectors.get()};
        kmeans->addBatchSinglePlace(0, num_leaves, state.data(), columns, &arena);
        kmeans->insertResultInto(state.data(), *coarse_result, &arena);
    }
    const auto coarse_vectors = assert_cast<const ColumnArray &>(*coarse_result).getDataPtr();
    if (coarse_vectors->empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Training derived no coarse centroids for the leaves");

    const auto nearest = assignNearest(centroids.vectors, coarse_vectors, context);
    const auto & positions = assert_cast<const ColumnUInt32 &>(*nearest).getData();
    for (size_t i = 0; i < num_leaves; ++i)
        centroids.nodes[i].parent = positions[i] + 1;

    auto vectors = IColumn::mutate(std::move(centroids.vectors));
    vectors->insertRangeFrom(*coarse_vectors, 0, coarse_vectors->size());
    centroids.vectors = std::move(vectors);
    for (size_t i = 0; i < coarse_vectors->size(); ++i)
        centroids.nodes.push_back({.level = 1, .id = i + 1, .parent = 0});
}

/// The rows of the centroids table for the trained centroids of epoch, as one generation (generation 0, see the centroids table). The
/// leaves, ordered by parent, get ranges of cluster ids of equal size covering the leaf ids of the epoch, so that the leaves under one
/// coarse centroid have neighbouring ids; the leaf ids of the clustering function are not kept. The centroids above the leaves get the
/// ids of their level (see ivfUpperLevelClusterId), and so do the parents.
Block buildCentroidsBlock(const IVFTrainedCentroids & centroids, UInt64 num_clusters, UInt64 epoch)
{
    const UInt64 first_leaf_id = ivfFirstLeafIdOfEpoch(epoch);
    const UInt64 end_cluster_id = ivfEndClusterIdOfEpoch(epoch);
    const UInt64 leaf_range = (end_cluster_id - first_leaf_id) / num_clusters;

    VectorWithMemoryTracking<size_t> order(centroids.nodes.size());
    iota(order.data(), order.size(), size_t{0});
    std::stable_sort(order.begin(), order.end(), [&](size_t lhs, size_t rhs)
    {
        const auto & a = centroids.nodes[lhs];
        const auto & b = centroids.nodes[rhs];
        return std::tie(a.level, a.parent, a.id) < std::tie(b.level, b.parent, b.id);
    });

    const size_t rows = order.size();
    auto levels = ColumnUInt8::create(rows);
    auto ids = ColumnUInt64::create(rows);
    auto ends = ColumnUInt64::create(rows);
    auto parents = ColumnUInt64::create(rows);
    auto vectors = centroids.vectors->cloneEmpty();
    vectors->reserve(rows);
    for (size_t row = 0, leaf = 0; row < rows; ++row)
    {
        const auto & node = centroids.nodes[order[row]];
        levels->getData()[row] = node.level;
        if (node.level == 0)
        {
            ids->getData()[row] = first_leaf_id + leaf * leaf_range;
            ++leaf;
            ends->getData()[row] = leaf == num_clusters ? end_cluster_id : first_leaf_id + leaf * leaf_range;
        }
        else
        {
            ids->getData()[row] = ivfUpperLevelClusterId(epoch, node.level, node.id);
            ends->getData()[row] = 0;
        }
        parents->getData()[row] = node.parent == 0 ? 0 : ivfUpperLevelClusterId(epoch, node.level + 1, node.parent);
        vectors->insertFrom(*centroids.vectors, order[row]);
    }

    /// The columns of the INSERT of IVFTraining.
    return Block{
        {std::move(levels), make_intrusive<DataTypeUInt8>(), "level"},
        {std::move(ids), make_intrusive<DataTypeUInt64>(), "cid"},
        {std::move(ends), make_intrusive<DataTypeUInt64>(), "cid_end"},
        {std::move(parents), make_intrusive<DataTypeUInt64>(), "parent"},
        {std::move(vectors), make_intrusive<DataTypeArray>(make_intrusive<DataTypeFloat32>()), "vec"},
        {ColumnUInt8::create(rows, static_cast<UInt8>(1)), make_intrusive<DataTypeUInt8>(), "active"},
        {ColumnUInt32::create(rows, 0), make_intrusive<DataTypeUInt32>(), "generation"},
        {ColumnUInt32::create(rows, static_cast<UInt32>(rows)), make_intrusive<DataTypeUInt32>(), "generation_size"}};
}

}

IVFTraining prepareIVFTraining(const StorageID & table_id, const StorageInMemoryMetadata & metadata, ContextPtr context)
{
    const IVFOrganization arguments = parseIVFOrganization(metadata.ivf_organization);
    const auto samples_table = resolveSamplesTable(arguments, table_id.getDatabaseName());
    const StorageID centroids_table_id = getIVFCentroidsTableID(table_id);

    Strings clustering_parameters;
    for (const auto & parameter : arguments.clustering_parameters)
        clustering_parameters.push_back(applyVisitor(FieldVisitorToString(), parameter));

    const auto [samples_storage, aggregate_function] = getClusteringFunction(arguments, samples_table, context);
    const auto result_form = checkClusteringResultType(aggregate_function->getResultType(), arguments.clustering_function);
    const UInt64 num_clusters = arguments.clustering_parameters[0].safeGet<UInt64>();

    /// Only the aggregation runs as a query, with the grants, row policies, memory and progress of the user's query; the result
    /// (at most the centroids) is turned into the rows of the centroids table in memory, see runIVFTraining.
    const String select_query = fmt::format("SELECT {}({})({}) FROM {}",
        backQuoteIfNeed(arguments.clustering_function), fmt::join(clustering_parameters, ", "),
        backQuoteIfNeed(arguments.vector_column), samples_storage->getStorageID().getFullTableName());
    const String insert_query = fmt::format(
        "INSERT INTO {} (level, cid, cid_end, parent, vec, active, generation, generation_size) VALUES",
        centroids_table_id.getFullTableName());

    /// The coarse level is trained with the seed of hierarchicalKMeans if the user gave one.
    UInt64 coarse_seed = 42;
    if (arguments.clustering_function == "hierarchicalKMeans" && arguments.clustering_parameters.size() > 4)
        coarse_seed = arguments.clustering_parameters[4].safeGet<UInt64>();

    return IVFTraining{
        .table_id = table_id,
        .select_query = select_query,
        .insert_query = insert_query,
        .num_clusters = num_clusters,
        .dimensions = arguments.dimensions,
        .cosine = arguments.distance_function == "cosineDistance",
        /// A tree returned by the clustering function is kept as it is, and must have a level 1 then, since the centroids of the
        /// table have two levels.
        .is_tree = result_form.is_tree,
        .with_coarse_level = num_clusters >= IVF_COARSE_LEVEL_MIN_LEAVES,
        .coarse_seed = coarse_seed};
}

static Block buildIVFCentroids(const IVFTraining & training, const ColumnWithTypeAndName & clustering_result, ContextPtr context)
{
    /// The query is analyzed again when it runs, after the samples table may have been replaced: its result is checked again, as
    /// in prepareIVFTraining, before its columns are read.
    if (checkClusteringResultType(clustering_result.type, clustering_result.name).is_tree != training.is_tree)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The clustering function {} returned {} while the centroids were trained, unlike when the CREATE query was analyzed",
            clustering_result.name, clustering_result.type->getName());
    IVFTrainedCentroids centroids = readClusteringResult(clustering_result);
    checkTrainedCentroids(centroids, training.dimensions, training.num_clusters, training.is_tree && training.with_coarse_level);
    if (training.cosine)
        normalizeTrainedCentroids(centroids);
    if (!training.is_tree && training.with_coarse_level)
    {
        deriveCoarseLevel(centroids, training.cosine, training.coarse_seed, context);
        if (training.cosine)
            normalizeTrainedCentroids(centroids);
    }
    return buildCentroidsBlock(centroids, training.num_clusters, /*epoch=*/ 0);
}

UInt64 runIVFTraining(const IVFTraining & training, ContextPtr query_context)
{
    /// The samples are read with the user, roles and therefore row policies of the query, and its progress is the progress of the
    /// query. The hidden objects are written internally, since they need no grants of the user.
    auto insert_context = Context::createCopy(query_context->getGlobalContext());
    insert_context->applySettingsChanges(query_context->getSettingsRef().changes());

    const Block result = executeInternalSelect(training.select_query, query_context, /*use_current_thread_group=*/ true);
    if (result.rows() != 1 || result.columns() != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The clustering query returned {} rows and {} columns", result.rows(), result.columns());
    return executeInternalInsert(training.insert_query, insert_context, buildIVFCentroids(training, result.getByPosition(0), insert_context));
}

namespace
{

/// The pipeline of a CREATE query of a table organized by IVF: trains the centroids, then adds the table to its database and starts it,
/// and returns one status row per phase. Running as a pipeline (rather than inside the interpreter) is what lets the client of the query keep the connection
/// and see progress, however long training takes: the server sends progress packets while the pipeline runs. If a phase fails, the
/// hidden objects are dropped again and the table is not created.
class IVFCreateSource final : public ISource
{
public:
    IVFCreateSource(IVFTraining training_, std::function<bool()> add_table_, std::function<void()> start_table_, ContextPtr context_)
        : ISource(std::make_shared<const Block>(getHeader()), /*enable_auto_progress=*/ false)
        , training(std::move(training_))
        , add_table(std::move(add_table_))
        , start_table(std::move(start_table_))
        , context(std::move(context_))
    {
    }

    ~IVFCreateSource() override
    {
        /// Also when the query is cancelled, which does not call generate again.
        dropInnerObjectsIfNotAdded();
    }

    String getName() const override { return "IVFCreate"; }

    static Block getHeader()
    {
        return Block{
            {ColumnString::create(), make_intrusive<DataTypeString>(), "phase"},
            {ColumnFloat64::create(), make_intrusive<DataTypeFloat64>(), "elapsed_seconds"},
            {ColumnString::create(), make_intrusive<DataTypeString>(), "details"}};
    }

protected:
    /// All the work is done by the first call, and the status rows are returned only once the table exists: a limit on the result
    /// (e.g. max_result_rows with result_overflow_mode = 'break') may stop the pipeline after any chunk.
    Chunk generate() override
    {
        if (done)
            return {};
        done = true;

        /// A failure drops the hidden objects here, before the exception reaches the client: in the destructor, the cleanup could
        /// run after the client's next query.
        try
        {
            return trainAndCreate();
        }
        catch (...)
        {
            dropInnerObjectsIfNotAdded();
            throw;
        }
    }

private:
    Chunk trainAndCreate()
    {
        Stopwatch training_watch;
        const UInt64 rows = runIVFTraining(training, context);
        const Float64 training_seconds = training_watch.elapsedSeconds();
        String training_details = fmt::format("{} clusters of {} dimensions", training.num_clusters, training.dimensions);
        if (rows > training.num_clusters)
            training_details += fmt::format(", {} coarse centroids", rows - training.num_clusters);

        Stopwatch create_watch;
        /// With IF NOT EXISTS, another query may have created the table while the centroids were trained: then this one stops, and
        /// its own hidden objects are dropped.
        const bool table_added = add_table();
        if (table_added)
        {
            /// From here on the table owns its hidden objects, even if starting it fails (the table stays, as with any CREATE).
            added = true;
            start_table();
        }
        const Float64 create_seconds = create_watch.elapsedSeconds();

        MutableColumns columns = getHeader().cloneEmptyColumns();
        columns[0]->insert("training");
        columns[1]->insert(training_seconds);
        columns[2]->insert(training_details);
        columns[0]->insert(table_added ? "created" : "exists");
        columns[1]->insert(create_seconds);
        columns[2]->insert(table_added
            ? fmt::format("table {} is ready", training.table_id.getFullTableName())
            : fmt::format("table {} was created by another query; this one is discarded", training.table_id.getFullTableName()));
        return Chunk(std::move(columns), 2);
    }

    void dropInnerObjectsIfNotAdded() noexcept
    {
        if (added || dropped)
            return;
        dropped = true;
        try
        {
            dropIVFInnerObjects(training.table_id, context, /*sync=*/ false);
        }
        catch (...)
        {
            tryLogCurrentException(getLogger("IVFCreate"), "Failed to drop the hidden objects after a failed CREATE");
        }
    }

    IVFTraining training;
    std::function<bool()> add_table;
    std::function<void()> start_table;
    ContextPtr context;
    bool done = false;
    bool added = false;
    bool dropped = false;
};

}

ASTPtr makeIVFOrganization(const ASTCreateQuery & create)
{
    auto organization = makeASTFunction("IVF");
    if (create.storage && create.storage->engine && create.storage->engine->arguments)
        for (const auto & argument : create.storage->engine->arguments->children)
            organization->arguments->children.push_back(argument->clone());
    return organization;
}

QueryPipeline makeIVFCreatePipeline(
    IVFTraining training, std::function<bool()> add_table, std::function<void()> start_table, ContextPtr context)
{
    return QueryPipeline(std::make_shared<IVFCreateSource>(
        std::move(training), std::move(add_table), std::move(start_table), std::move(context)));
}

bool rewriteIVFSelfReferences(const StorageID & table_id, ColumnsDescription & columns)
{
    if (table_id.uuid == UUIDHelpers::Nil)
        return false;
    const String table_uuid = toString(table_id.uuid);

    /// Replaces the name of this table in __ivfAssign(..., 'table') by its UUID.
    std::function<bool(const ASTPtr &)> rewrite = [&](const ASTPtr & ast)
    {
        bool changed = false;
        if (const auto * function = ast->as<ASTFunction>(); function && function->name == "__ivfAssign" && function->arguments
            && function->arguments->children.size() == 2)
        {
            if (auto * literal = function->arguments->children[1]->as<ASTLiteral>(); literal && literal->value.getType() == Field::Types::String)
            {
                auto name = QualifiedTableName::tryParseFromString(literal->value.safeGet<String>());
                if (name && name->table == table_id.getTableName() && (name->database.empty() || name->database == table_id.getDatabaseName()))
                {
                    literal->value = table_uuid;
                    changed = true;
                }
            }
        }
        for (const auto & child : ast->children)
            changed |= rewrite(child);
        return changed;
    };

    std::vector<std::pair<String, ASTPtr>> rewritten;
    for (const auto & column : columns)
    {
        if (!column.default_desc.expression)
            continue;
        ASTPtr expression = column.default_desc.expression->clone();
        if (rewrite(expression))
            rewritten.emplace_back(column.name, expression);
    }
    for (const auto & [name, expression] : rewritten)
        columns.modify(name, [&](ColumnDescription & description) { description.default_desc.expression = expression; });
    return !rewritten.empty();
}

std::shared_ptr<IVFMergeObserver> IVFMergeObserver::tryCreate(
    const StorageInMemoryMetadata & metadata, const StorageID & table_id, const String & part_name)
{
    if (!metadata.hasIVFOrganization())
        return nullptr;
    const IVFOrganization arguments = parseIVFOrganization(metadata.ivf_organization);
    if (arguments.target_cluster_size == 0)
        return nullptr;
    return std::shared_ptr<IVFMergeObserver>(
        new IVFMergeObserver(arguments.cluster_id_column, arguments.target_cluster_size, table_id, part_name));
}

IVFMergeObserver::IVFMergeObserver(String cluster_id_column_, UInt64 target_cluster_size_, StorageID table_id_, String part_name_)
    : cluster_id_column(std::move(cluster_id_column_))
    , target_cluster_size(target_cluster_size_)
    , table_id(std::move(table_id_))
    , part_name(std::move(part_name_))
{
}

void IVFMergeObserver::consume(const Block & block)
{
    const auto column = block.getByName(cluster_id_column).column->convertToFullColumnIfConst()->convertToFullColumnIfSparse();
    const auto & cluster_ids = assert_cast<const ColumnUInt64 &>(*column).getData();
    for (const UInt64 cluster_id : cluster_ids)
    {
        if (!has_cluster || cluster_id != cluster)
        {
            closeCluster();
            has_cluster = true;
            cluster = cluster_id;
        }
        ++cluster_rows;
    }
}

void IVFMergeObserver::closeCluster()
{
    if (!has_cluster)
        return;
    ++num_clusters;
    if (cluster_rows > target_cluster_size)
        ++num_large_clusters;
    if (cluster_rows > largest_cluster_rows)
    {
        largest_cluster = cluster;
        largest_cluster_rows = cluster_rows;
    }
    has_cluster = false;
    cluster_rows = 0;
}

void IVFMergeObserver::finish()
{
    closeCluster();
    if (num_large_clusters == 0)
        return;
    LOG_INFO(getLogger("IVFMergeObserver"),
        "Merge into part {} of IVF table {}: {} of {} clusters exceed target_cluster_size = {} (largest: cluster {} with {} rows); "
        "they could be split here",
        part_name, table_id.getNameForLogs(), num_large_clusters, num_clusters, target_cluster_size, largest_cluster, largest_cluster_rows);
}

bool isIVFInnerObject(const StorageID & table_id)
{
    static constexpr std::string_view prefix = "_ivf_quantizer_";
    UUID owner_uuid;
    return table_id.table_name.starts_with(prefix) && tryParse(owner_uuid, table_id.table_name.substr(prefix.size()));
}

void removeResultSettingsForIVFInternalQuery(ContextMutablePtr context)
{
    context->setSetting("max_result_rows", Field(UInt64(0)));
    context->setSetting("max_result_bytes", Field(UInt64(0)));
    /// The settings which shape the final query or its result for the user, as in `ClusterProxy::stripInitiatorOnlySettings`.
    context->setSetting("limit", Field(UInt64(0)));
    context->setSetting("offset", Field(UInt64(0)));
    context->setSetting("page", Field(Float64(0)));
    for (const char * setting : {"select", "filter", "order", "sort", "additional_result_filter", "format", "input_format", "output_format",
             "default_format", "compression", "implicit_table_at_top_level"})
        context->setSetting(setting, Field(String()));
    /// The filters of the HTTP interface (the `filter` parameter, URL paths) are kept apart from the `filter` setting.
    context->setHTTPCombinedFilter({});
}


std::shared_ptr<const IIVFCentroids> getIVFCentroids(
    const String & table_uuid, const ContextPtr & context, bool for_insert, const IVFCentroidsBuilder & build)
{
    UUID uuid;
    if (!tryParse(uuid, table_uuid) || uuid == UUIDHelpers::Nil)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected the UUID of a ClusteredVectorMergeTree table, got '{}'", table_uuid);

    auto throw_unknown = [&]
    { throw Exception(ErrorCodes::UNKNOWN_TABLE, "There is no ClusteredVectorMergeTree table with UUID {}", table_uuid); };

    const auto [database, storage] = DatabaseCatalog::instance().tryGetByUUID(uuid);
    if (!storage)
        throw_unknown();
    /// A table which the user may not see (as in `system.tables`) is reported as unknown, so that its UUID does not tell its name or
    /// engine.
    const StorageID table_id = storage->getStorageID();
    if (!context->getAccess()->isGranted(AccessType::SHOW_TABLES, table_id.getDatabaseName(), table_id.getTableName()))
        throw_unknown();
    const auto table = castStorage<StorageMergeTree>(storage, DeferredTable::Load);
    const auto metadata = table ? table->getInMemoryMetadataPtr(context, /*bypass_metadata_cache=*/ false) : nullptr;
    if (!metadata || !metadata->hasIVFOrganization())
        throw_unknown();

    const IVFOrganization organization = parseIVFOrganization(metadata->ivf_organization);
    /// A writer inserts the vector column (the cluster id is computed from it), so `INSERT` on that column is enough.
    if (!for_insert
        || !context->getAccess()->isGranted(
            AccessType::INSERT, table_id.getDatabaseName(), table_id.getTableName(), organization.vector_column))
        context->checkAccess(AccessType::SELECT, table_id.getDatabaseName(), table_id.getTableName(), organization.vector_column);

    const StorageID centroids_table_id = getIVFCentroidsTableID(table_id);
    const auto centroids_table = castStorage<MergeTreeData>(
        DatabaseCatalog::instance().getTable(centroids_table_id, context->getGlobalContext()), DeferredTable::Load);
    if (!centroids_table)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Centroids table {} is not a MergeTree table", centroids_table_id.getNameForLogs());

    /// The parts change with every write of the centroids table (and with its merges, which only rebuild the same centroids).
    SipHash hash;
    for (const auto & parts : {centroids_table->getDataPartsVectorForInternalUsage(), centroids_table->getPatchPartsVectorForInternalUsage()})
    {
        hash.update(parts.size());
        for (const auto & part : parts)
            hash.update(part->name);
    }
    const UInt128 version = hash.get128();

    /// Held while the centroids are built: the queries which need them would only build them as well.
    auto & cache = table->getIVFCentroidsCache();
    std::lock_guard lock(cache.mutex);
    if (cache.centroids && cache.version == version)
        return cache.centroids;

    /// The leaves of complete generations which are neither inactive nor split. A generation is complete when it has as many rows as
    /// its generation_size, so a partially written generation is ignored (a cluster is retired only by a complete split). With many
    /// clusters, training writes a coarse level (level 1) as well, which is read with the level and parent of every centroid, so that
    /// a vector is compared with the coarse centroids first and then only with the leaves under the nearest ones.
    const String centroids = centroids_table_id.getFullTableName();
    const String complete_generations = fmt::format(
        "(SELECT generation FROM {} GROUP BY generation HAVING count() = any(generation_size))", centroids);
    const String active_leaves = fmt::format(
        "level = 0 AND active AND cid NOT IN (SELECT split_from FROM {0} WHERE split_from != 0 AND generation IN {1})",
        centroids, complete_generations);
    const bool two_levels = organization.clustering_parameters[0].safeGet<UInt64>() >= IVF_COARSE_LEVEL_MIN_LEAVES;
    const String query = two_levels
        ? fmt::format("SELECT cid, vec, level, parent FROM {0} WHERE generation IN {1} AND (({2}) OR level = 1)",
            centroids, complete_generations, active_leaves)
        : fmt::format("SELECT cid, vec FROM {0} WHERE generation IN {1} AND {2}", centroids, complete_generations, active_leaves);

    /// Read internally: the centroids are shared by all users of the table, and belong to the table like the inner table of a
    /// materialized view.
    auto read_context = Context::createCopy(context->getGlobalContext());
    const Block rows = executeInternalSelect(query, read_context, /*use_current_thread_group=*/ false);

    cache.centroids = build(rows, organization, centroids_table_id.getNameForLogs());
    cache.version = version;
    return cache.centroids;
}

}
