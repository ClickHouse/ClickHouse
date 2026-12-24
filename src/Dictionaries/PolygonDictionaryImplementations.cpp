#include <Core/NamesAndTypes.h>
#include <Dictionaries/DictionaryFactory.h>
#include <Dictionaries/PolygonDictionaryImplementations.h>

#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <Dictionaries/ClickHouseDictionarySource.h>
#include <Dictionaries/DictionarySourceHelpers.h>
#include <Interpreters/CancellationBudget.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExternalLoader.h>
#include <Common/CurrentThread.h>
#include <Common/Stopwatch.h>
#include <Common/logger_useful.h>
#include <Core/Settings.h>

namespace DB
{
namespace Setting
{
    extern const SettingsBool dictionary_use_async_executor;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace
{

/// Throws when the loading is no longer needed, or when the query that started it is killed or exceeds its time limit.
std::function<void()> makeGridBuildCancellationCheck()
{
    auto loading_check = ExternalLoader::getLoadingCancellationCheck();
    if (!CurrentThread::getGroup())
        return loading_check;

    return [loading_stop_check = std::move(loading_check)]
    {
        loading_stop_check();

        /// Runs for every candidate polygon on all threads of the build: look the query up at most once per period on each thread.
        static constexpr UInt64 query_check_period_ns = 10'000'000;
        thread_local UInt32 calls_until_clock = 0;
        if (calls_until_clock)
        {
            --calls_until_clock;
            return;
        }
        calls_until_clock = 7;
        thread_local UInt64 next_query_check_ns = 0;
        const UInt64 now_ns = clock_gettime_ns(CLOCK_MONOTONIC_COARSE);
        if (now_ns < next_query_check_ns)
            return;
        next_query_check_ns = now_ns + query_check_period_ns;

        if (const auto check = makeCancellationCheck("polygon dictionary grid build"))
            check();
    };
}

template <class Grid>
void logReducedGridDepth(const IPolygonDictionary & dictionary, const Grid & grid, size_t max_depth)
{
    if (grid.getMaxDepth() < max_depth)
        LOG_INFO(getLogger("PolygonDictionary"),
            "The grid index of {} is built with MAX_DEPTH {} instead of {}: a deeper grid takes more than {} times the memory of the polygons",
            dictionary.getFullName(), grid.getMaxDepth(), max_depth, Grid::kMaxBytesPerPolygonByte);
}

}

PolygonDictionarySimple::PolygonDictionarySimple(
        const StorageID & dict_id_,
        const DictionaryStructure & dict_struct_,
        DictionarySourcePtr source_ptr_,
        const DictionaryLifetime dict_lifetime_,
        Configuration configuration_)
    : IPolygonDictionary(dict_id_, dict_struct_, std::move(source_ptr_), dict_lifetime_, configuration_)
{
    calculateBytesAllocated();
}

std::shared_ptr<IExternalLoadable> PolygonDictionarySimple::clone() const
{
    return std::make_shared<PolygonDictionarySimple>(
            this->getDictionaryID(),
            this->dict_struct,
            this->source_ptr->clone(),
            this->dict_lifetime,
            this->configuration);
}

bool PolygonDictionarySimple::find(const Point & point, size_t & polygon_index) const
{
    bool found = false;
    for (size_t i = 0; i < polygons.size(); ++i)
    {
        if (Geo::float32PointInPolygon(point, polygons[i]) >= 0)
        {
            polygon_index = i;
            found = true;
            break;
        }
    }
    return found;
}

PolygonDictionaryIndexEach::PolygonDictionaryIndexEach(
        const StorageID & dict_id_,
        const DictionaryStructure & dict_struct_,
        DictionarySourcePtr source_ptr_,
        const DictionaryLifetime dict_lifetime_,
        Configuration configuration_,
        size_t min_intersections_,
        size_t max_depth_)
        : IPolygonDictionary(dict_id_, dict_struct_, std::move(source_ptr_), dict_lifetime_, configuration_),
          grid(min_intersections_, max_depth_, polygons, makeGridBuildCancellationCheck()),
          min_intersections(min_intersections_),
          max_depth(max_depth_)
{
    buckets.reserve(polygons.size());
    for (const auto & polygon : polygons)
    {
        VectorWithMemoryTracking<Polygon> single;
        single.emplace_back(polygon);
        buckets.emplace_back(single);
    }
    calculateBytesAllocated();
    logReducedGridDepth(*this, grid, max_depth);
}

std::shared_ptr<IExternalLoadable> PolygonDictionaryIndexEach::clone() const
{
    return std::make_shared<PolygonDictionaryIndexEach>(
            this->getDictionaryID(),
            this->dict_struct,
            this->source_ptr->clone(),
            this->dict_lifetime,
            this->configuration,
            this->min_intersections,
            this->max_depth);
}

size_t PolygonDictionaryIndexEach::getIndexBytesAllocated() const
{
    size_t total = grid.getBytesAllocated();
    total += buckets.capacity() * sizeof(SlabsPolygonIndex);
    for (const auto & bucket : buckets)
        total += bucket.getBytesAllocated();
    return total;
}

bool PolygonDictionaryIndexEach::find(const Point & point, size_t & polygon_index) const
{
    const auto * cell = grid.find(point.x, point.y);
    if (cell)
    {
        for (const auto & candidate : cell->polygon_ids)
        {
            size_t unused = 0;
            if (buckets[candidate].find(point, unused))
            {
                polygon_index = candidate;
                return true;
            }
        }
        if (cell->first_covered != FinalCell::kNone)
        {
            polygon_index = cell->first_covered;
            return true;
        }
    }
    return false;
}

PolygonDictionaryIndexCell::PolygonDictionaryIndexCell(
    const StorageID & dict_id_,
    const DictionaryStructure & dict_struct_,
    DictionarySourcePtr source_ptr_,
    const DictionaryLifetime dict_lifetime_,
    Configuration configuration_,
    size_t min_intersections_,
    size_t max_depth_)
    : IPolygonDictionary(dict_id_, dict_struct_, std::move(source_ptr_), dict_lifetime_, configuration_),
      index(min_intersections_, max_depth_, polygons, makeGridBuildCancellationCheck()),
      min_intersections(min_intersections_),
      max_depth(max_depth_)
{
    calculateBytesAllocated();
    logReducedGridDepth(*this, index, max_depth);
}

std::shared_ptr<IExternalLoadable> PolygonDictionaryIndexCell::clone() const
{
    return std::make_shared<PolygonDictionaryIndexCell>(
            this->getDictionaryID(),
            this->dict_struct,
            this->source_ptr->clone(),
            this->dict_lifetime,
            this->configuration,
            this->min_intersections,
            this->max_depth);
}

size_t PolygonDictionaryIndexCell::getIndexBytesAllocated() const
{
    return index.getBytesAllocated();
}

bool PolygonDictionaryIndexCell::find(const Point & point, size_t & polygon_index) const
{
    const auto * cell = index.find(point.x, point.y);
    if (cell)
    {
        if (!(cell->corresponding_ids).empty() && cell->index.find(point, polygon_index))
        {
            polygon_index = cell->corresponding_ids[polygon_index];
            return true;
        }
        if (cell->first_covered != FinalCellWithSlabs::kNone)
        {
            polygon_index = cell->first_covered;
            return true;
        }
    }
    return false;
}

template <class PolygonDictionary>
DictionaryPtr createLayout(const std::string & /*name*/,
                           const DictionaryStructure & dict_struct,
                           const Poco::Util::AbstractConfiguration & config,
                           const std::string & config_prefix,
                           DictionarySourcePtr source_ptr,
                           ContextPtr global_context,
                           bool /*created_from_ddl*/)
{
    const String name = config.getString(config_prefix + ".name");

    if (!dict_struct.key)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "'key' is required for a polygon dictionary");
    if (dict_struct.key->size() != 1)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The 'key' should consist of a single attribute for a polygon dictionary");

    const auto key_type = (*dict_struct.key)[0].type;
    const auto f64 = make_intrusive<DataTypeFloat64>();
    const auto multi_polygon_array = DataTypeArray(make_intrusive<DataTypeArray>(make_intrusive<DataTypeArray>(make_intrusive<DataTypeArray>(f64))));
    const auto multi_polygon_tuple = DataTypeArray(
        make_intrusive<DataTypeArray>(make_intrusive<DataTypeArray>(make_intrusive<DataTypeTuple>(DataTypes{f64, f64}))));
    const auto simple_polygon_array = DataTypeArray(make_intrusive<DataTypeArray>(f64));
    const auto simple_polygon_tuple = DataTypeArray(make_intrusive<DataTypeTuple>(DataTypes{f64, f64}));

    IPolygonDictionary::InputType input_type = {};
    IPolygonDictionary::PointType point_type = {};

    if (key_type->equals(multi_polygon_array))
    {
        input_type = IPolygonDictionary::InputType::MultiPolygon;
        point_type = IPolygonDictionary::PointType::Array;
    }
    else if (key_type->equals(multi_polygon_tuple))
    {
        input_type = IPolygonDictionary::InputType::MultiPolygon;
        point_type = IPolygonDictionary::PointType::Tuple;
    }
    else if (key_type->equals(simple_polygon_array))
    {
        input_type = IPolygonDictionary::InputType::SimplePolygon;
        point_type = IPolygonDictionary::PointType::Array;
    }
    else if (key_type->equals(simple_polygon_tuple))
    {
        input_type = IPolygonDictionary::InputType::SimplePolygon;
        point_type = IPolygonDictionary::PointType::Tuple;
    }
    else
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The key type {} is not one of the following allowed types for a polygon dictionary: {} {} {} {} ",
            key_type->getName(),
            multi_polygon_array.getName(),
            multi_polygon_tuple.getName(),
            simple_polygon_array.getName(),
            simple_polygon_tuple.getName());
    }

    const auto & layout_prefix = config_prefix + ".layout";
    Poco::Util::AbstractConfiguration::Keys keys;
    config.keys(layout_prefix, keys);
    const auto & dict_prefix = layout_prefix + "." + keys.front();

    ContextMutablePtr context = copyContextAndApplySettingsFromDictionaryConfig(global_context, config, config_prefix);
    const auto * clickhouse_source = dynamic_cast<const ClickHouseDictionarySource *>(source_ptr.get());
    bool use_async_executor = clickhouse_source && clickhouse_source->isLocal() && context->getSettingsRef()[Setting::dictionary_use_async_executor];

    IPolygonDictionary::Configuration configuration
    {
        .input_type = input_type,
        .point_type = point_type,
        .store_polygon_key_column = config.getBool(dict_prefix + ".store_polygon_key_column", false),
        .use_async_executor = use_async_executor,
    };

    if (dict_struct.range_min || dict_struct.range_max)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "{}: elements range_min and range_max should be defined only "
            "for a dictionary of layout 'range_hashed'",
            name);

    const DictionaryLifetime dict_lifetime{config, config_prefix + ".lifetime"};

    const auto dict_id = StorageID::fromDictionaryConfig(config, config_prefix);

    if constexpr (std::is_same_v<PolygonDictionary, PolygonDictionaryIndexEach> || std::is_same_v<PolygonDictionary, PolygonDictionaryIndexCell>)
    {
        size_t max_depth = config.getUInt(dict_prefix + ".max_depth", PolygonDictionary::kMaxDepthDefault);
        size_t min_intersections = config.getUInt(dict_prefix + ".min_intersections", PolygonDictionary::kMinIntersectionsDefault);
        return std::make_unique<PolygonDictionary>(dict_id, dict_struct, std::move(source_ptr), dict_lifetime, configuration, min_intersections, max_depth);
    }
    else
        return std::make_unique<PolygonDictionary>(dict_id, dict_struct, std::move(source_ptr), dict_lifetime, configuration);
}

void registerDictionaryPolygon(DictionaryFactory & factory);
void registerDictionaryPolygon(DictionaryFactory & factory)
{
    factory.registerLayout("polygon_simple", createLayout<PolygonDictionarySimple>, true, true, Documentation{
        .description = "A polygon dictionary that performs a linear scan over all polygons for each queried point. The simplest but slowest polygon layout.",
        .syntax = "LAYOUT(POLYGON_SIMPLE())",
        .related = {"polygon"}});
    factory.registerLayout("polygon_index_each", createLayout<PolygonDictionaryIndexEach>, true, true, Documentation{
        .description = "A polygon dictionary that builds a separate grid index for each polygon.",
        .syntax = "LAYOUT(POLYGON_INDEX_EACH())",
        .related = {"polygon"}});
    factory.registerLayout("polygon_index_cell", createLayout<PolygonDictionaryIndexCell>, true, true, Documentation{
        .description = "A polygon dictionary that builds a single grid index over all polygons.",
        .syntax = "LAYOUT(POLYGON_INDEX_CELL())",
        .related = {"polygon"}});

    /// Alias to the most performant dictionary type - polygon_index_cell
    factory.registerLayout("polygon", createLayout<PolygonDictionaryIndexCell>, true, true, Documentation{
        .description = R"DOCS_MD(
import CloudDetails from '/snippets/_snippet_dictionary_in_cloud.mdx';

# Polygon dictionaries

The `polygon` (`POLYGON`) dictionary is optimized for point-in-polygon queries, essentially "reverse geocoding" lookups.
Given a coordinate (latitude/longitude), it efficiently finds which polygon/region (from a set of many polygons, such as country or region boundaries) contains that point.
It's well-suited for mapping location coordinates to their containing region.

<Frame>
<iframe src="https://www.youtube.com/embed/FyRsriQp46E?si=Kf8CXoPKEpGQlC-Y" title="Polygon Dictionaries in ClickHouse" frameborder="0" allow="accelerometer; autoplay; clipboard-write; encrypted-media; gyroscope; picture-in-picture; web-share" referrerpolicy="strict-origin-when-cross-origin" allowfullscreen></iframe>
</Frame>

Example of configuring a polygon dictionary:

<CloudDetails />

<Tabs>
<Tab title="DDL">

```sql
CREATE DICTIONARY polygon_dict_name (
    key Array(Array(Array(Array(Float64)))),
    name String,
    value UInt64
)
PRIMARY KEY key
LAYOUT(POLYGON(STORE_POLYGON_KEY_COLUMN 1))
...
```

</Tab>
<Tab title="Configuration file">

```xml
<dictionary>
    <structure>
        <key>
            <attribute>
                <name>key</name>
                <type>Array(Array(Array(Array(Float64))))</type>
            </attribute>
        </key>

        <attribute>
            <name>name</name>
            <type>String</type>
            <null_value></null_value>
        </attribute>

        <attribute>
            <name>value</name>
            <type>UInt64</type>
            <null_value>0</null_value>
        </attribute>
    </structure>

    <layout>
        <polygon>
            <store_polygon_key_column>1</store_polygon_key_column>
        </polygon>
    </layout>

    ...
</dictionary>
```

</Tab>
</Tabs>
<br/>

When configuring the polygon dictionary, the key must have one of two types:

- A simple polygon. It is an array of points.
- MultiPolygon. It is an array of polygons. Each polygon is a two-dimensional array of points. The first element of this array is the outer boundary of the polygon, and subsequent elements specify areas to be excluded from it.

Points can be specified as an array or a tuple of their coordinates. In the current implementation, only two-dimensional points are supported.

The user can upload their own data in all formats supported by ClickHouse.

There are 3 types of [in-memory storage](/reference/statements/create/dictionary/layouts/overview#storing-dictionaries-in-memory) available:

| Layout | Description |
|---|---|
| `POLYGON_SIMPLE` | Naive implementation. A linear pass through all polygons is made for each query, checking membership without additional indexes. |
| `POLYGON_INDEX_EACH` | A separate index is built for each polygon, allowing fast membership checks in most cases (optimized for geographical regions). A grid is superimposed on the area, recursively dividing cells into 16 equal parts. Division stops when recursion depth reaches `MAX_DEPTH` or a cell crosses no more than `MIN_INTERSECTIONS` polygons. Since version 27.1, a grid that would take more than 64 times the memory of the polygons is built with the deepest smaller `MAX_DEPTH` that fits, or with `MAX_DEPTH 0` (a single cell) when none does. |
| `POLYGON_INDEX_CELL` | Also creates the grid described above with the same options. For each leaf cell, an index is built on all polygon pieces that fall into it, allowing fast query responses. |
| `POLYGON` | Synonym for `POLYGON_INDEX_CELL`. |

Dictionary queries are carried out using standard [functions](/reference/functions/regular-functions/ext-dict-functions) for working with dictionaries.
An important difference is that here the keys will be the points for which you want to find the polygon containing them.

**Example**

Example of working with the dictionary defined above:

```sql
CREATE TABLE points (
    x Float64,
    y Float64
)
...
SELECT tuple(x, y) AS key, dictGet(dict_name, 'name', key), dictGet(dict_name, 'value', key) FROM points ORDER BY x, y;
```

As a result of executing the last command for each point in the 'points' table, a minimum area polygon containing this point will be found, and the requested attributes will be output.

**Example**

You can read columns from polygon dictionaries via SELECT query, just turn on the `store_polygon_key_column = 1` in the dictionary configuration or corresponding DDL-query.

```sql title="Query"
CREATE TABLE polygons_test_table
(
    key Array(Array(Array(Tuple(Float64, Float64)))),
    name String
) ENGINE = MergeTree
ORDER BY tuple();

INSERT INTO polygons_test_table VALUES ([[[(3, 1), (0, 1), (0, -1), (3, -1)]]], 'Value');

CREATE DICTIONARY polygons_test_dictionary
(
    key Array(Array(Array(Tuple(Float64, Float64)))),
    name String
)
PRIMARY KEY key
SOURCE(CLICKHOUSE(TABLE 'polygons_test_table'))
LAYOUT(POLYGON(STORE_POLYGON_KEY_COLUMN 1))
LIFETIME(0);

SELECT * FROM polygons_test_dictionary;
```

```text title="Response"
┌─key─────────────────────────────┬─name──┐
│ [[[(3,1),(0,1),(0,-1),(3,-1)]]] │ Value │
└─────────────────────────────────┴───────┘
```
)DOCS_MD",
        .syntax = "LAYOUT(POLYGON())",
        .related = {"polygon_simple", "polygon_index_each", "polygon_index_cell"}});
}

}
