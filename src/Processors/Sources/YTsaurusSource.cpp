#include "config.h"

#if USE_YTSAURUS
#include <Processors/Sources/YTsaurusSource.h>
#include <Storages/YTsaurus/YTsaurusSettings.h>
#include <Processors/Sources/NullSource.h>
#include <Columns/IColumn.h>
#include <Common/StringUtils.h>
#include <Common/quoteString.h>
#include <Common/re2.h>
#include <Poco/String.h>
#include <DataTypes/DataTypeString.h>
#include <fmt/ranges.h>
#include <algorithm>
#include <ranges>
#include <optional>
#include <cstddef>
#include <memory>
#include <utility>

namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
    extern const int LOGICAL_ERROR;
    extern const int INCORRECT_DATA;
}

namespace YTsaurusSetting
{
    extern const YTsaurusSettingsBool check_table_schema;
    extern const YTsaurusSettingsBool skip_unknown_columns;
    extern const YTsaurusSettingsBool force_read_table;
    extern const YTsaurusSettingsBool use_lock;
    extern const YTsaurusSettingsMilliseconds transaction_timeout_ms;
    extern const YTsaurusSettingsUInt64 min_rows_for_spawn_stream;
    extern const YTsaurusSettingsUInt64 max_streams;
    extern const YTsaurusSettingsUInt64 lookup_max_rows_per_query;
    extern const YTsaurusSettingsUInt64 select_page_size;
    extern const YTsaurusSettingsUInt64Auto input_row_limit;
    extern const YTsaurusSettingsUInt64Auto output_row_limit;
}

YTsaurusTableSourceStaticTable::YTsaurusTableSourceStaticTable(
    YTsaurusClientPtr client_, const String & cypress_path_, std::pair<size_t, size_t> rows_range_, const YTsaurusTableSourceOptions & source_options_, const SharedHeader & sample_block_, const UInt64 & max_block_size_)
    : ISource(std::make_shared<const Block>(sample_block_->cloneEmpty()))
    , client(std::move(client_))
    , cypress_path(cypress_path_)
    , rows_range(std::move(rows_range_))
    , source_options(source_options_)
    , sample_block(sample_block_)
    , max_block_size(max_block_size_)
    , json_row_format(nullptr)
{
}

Chunk YTsaurusTableSourceStaticTable::generate()
{
    if (!json_row_format)
    {
        FormatSettings format_settings{.skip_unknown_fields = source_options.settings[YTsaurusSetting::skip_unknown_columns]};
        format_settings.json.read_map_as_array_of_tuples = true;
        /// YTsaurus stores `timestamp`/`timestamp64` as raw ticks (microseconds for the mapped `DateTime64(6)`), not as
        /// Unix seconds, so an unquoted number must be read as the raw underlying value.
        format_settings.read_datetime_number_as_raw_value = true;
        read_buffer = client->readTable(cypress_path, rows_range);

        json_row_format = std::make_unique<JSONEachRowRowInputFormat>(
            *read_buffer.get(), sample_block, IRowInputFormat::Params({.max_block_size_rows = max_block_size}), format_settings, false);

    }
    return json_row_format->read();
}

/// YT formats double placeholders with fewer digits than its text YSON writer. Keep finite doubles
/// as numeric literals for an exact range bound. Other values, including binary strings, travel in the request body.
static String cursorTuple(std::string_view cursor, String & parameters)
{
    static const re2::RE2 scalar(
        R"re(("(?:[^"\\]|\\[\s\S])*"|#|%true|%false|%[-+]?inf|)re"
        R"re((-?[0-9]+(?:\.[0-9]*(?:[eE][+-]?[0-9]+)?|[eE][+-]?[0-9]+))|-?[0-9]+u?);)re",
        re2::RE2::Latin1);
    if (!cursor.starts_with('[') || !cursor.ends_with(']') || cursor.size() <= 2)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid YTsaurus pagination cursor");
    cursor.remove_prefix(1);
    cursor.remove_suffix(1);

    Names expressions;
    String placeholders;
    while (!cursor.empty())
    {
        std::string_view value;
        std::string_view floating_point;
        if (!re2::RE2::Consume(&cursor, scalar, &value, &floating_point))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid scalar in YTsaurus pagination cursor");
        if (!floating_point.empty())
            expressions.emplace_back(floating_point);
        else
        {
            placeholders += fmt::format("k{}={};", expressions.size(), value);
            expressions.emplace_back(fmt::format("{{k{}}}", expressions.size()));
        }
    }
    parameters = placeholders.empty() ? String{} : fmt::format("{{placeholder_values={{{}}};}}", placeholders);
    return fmt::format("({})", fmt::join(expressions, ", "));
}

bool YTsaurusTableSourceDynamicTableSelect::preparePage(Pagination & page)
{
    if (!page.key.empty())
    {
        page.rows_left = page.page_size;
        auto & suffix = select_rows_options.query_suffix;
        suffix.clear();
        if (!page.cursor.empty())
            suffix = fmt::format(" WHERE ({}) > {}", page.key, cursorTuple(page.cursor, select_rows_options.yson_parameters));
        suffix += page.order_by_limit;
        return true;
    }

    for (; page.tablet_index < page.tablets.size(); ++page.tablet_index)
    {
        const auto & tablet = page.tablets[page.tablet_index];
        if (tablet.begin == tablet.end)
            continue;
        page.rows_left = std::min(page.page_size, tablet.end - tablet.begin);
        /// Bind the system columns here so a projection alias cannot change the range.
        select_rows_options.query_suffix = fmt::format(
            " WHERE ([$tablet_index] AS [$tablet_index]) = {} AND ([$row_index] AS [$row_index]) >= {} AND [$row_index] < {}",
            page.tablet_index, tablet.begin, tablet.begin + page.rows_left);
        return true;
    }

    /// A reshard can move a different tablet to the same index, with the same number of rows.
    auto current = client->getNodeAttribute(cypress_path, "tablets").extract<Poco::JSON::Array::Ptr>();
    const auto same_tablet = [&page](const Poco::Dynamic::Var & item, size_t i)
    {
        const auto & tablet = item.extract<Poco::JSON::Object::Ptr>();
        return tablet->getValue<size_t>("index") == i && tablet->getValue<String>("tablet_id") == page.tablets[i].id;
    };
    if (!std::ranges::equal(*current, std::views::iota(size_t{0}, page.tablets.size()), same_tablet))
        throw Exception(ErrorCodes::INCORRECT_DATA, "YTsaurus tablets changed while reading {}", cypress_path);
    return false;
}

YTsaurusTableSourceDynamicTableSelect::YTsaurusTableSourceDynamicTableSelect(
    YTsaurusClientPtr client_,
    const String & cypress_path_,
    const SharedHeader & sample_block_,
    const UInt64 & max_block_size_,
    bool format_skip_unknown_columns_,
    std::optional<String> select_rows_columns_,
    const YTsaurusSelectRowsOptions & select_rows_options_,
    UInt64 page_size,
    YTsaurusClient::PaginationInfo * pagination_table,
    YTsaurusTableLockPtr table_lock_)
    : ISource(std::make_shared<const Block>(sample_block_->cloneEmpty()))
    , client(std::move(client_))
    , cypress_path(cypress_path_)
    , sample_block(sample_block_)
    , max_block_size(max_block_size_)
    , format_settings({.skip_unknown_fields = format_skip_unknown_columns_})
    , select_rows_columns(std::move(select_rows_columns_))
    , select_rows_options(select_rows_options_)
    , table_lock(table_lock_)
{
    format_settings.json.read_map_as_array_of_tuples = true;
    /// YTsaurus stores `timestamp`/`timestamp64` as raw ticks (microseconds for the mapped `DateTime64(6)`), not as
    /// Unix seconds, so an unquoted number must be read as the raw underlying value.
    format_settings.read_datetime_number_as_raw_value = true;
    if (!pagination_table)
        return;

    const auto quoted_names = [](const Names & names)
    {
        return fmt::format("{}", fmt::join(names | std::views::transform(backQuote), ", "));
    };
    if (!select_rows_columns)
        select_rows_columns = quoted_names(sample_block->getNames());

    pagination = std::make_unique<Pagination>(page_size);
    pagination->tablets = std::move(pagination_table->tablets);
    select_rows_options.timestamp = pagination_table->timestamp;
    if (pagination_table->key_columns.empty())
        return;
    if (Poco::trim(*select_rows_columns) == "*")
    {
        if (client->getConnectionInfo().encode_utf8 && !std::ranges::all_of(pagination_table->column_names | std::views::join, isASCII))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Set `encode_utf8` to 0 to expand `*` with non-ASCII column names");
        select_rows_columns = quoted_names(pagination_table->column_names);
    }
    const auto & keys = pagination_table->key_columns;
    pagination->key = quoted_names(keys);
    /// YT resolves aliases throughout the query. Reserve the physical keys so a projection cannot change the cursor.
    const auto bind_key = [](const String & name) { return fmt::format("({0} AS {0})", backQuote(name)); };
    pagination->order_by_limit = fmt::format(" ORDER BY {} LIMIT {}", fmt::join(keys | std::views::transform(bind_key), ", "), page_size);
    String cursor_name = "__clickhouse_yt_cursor";
    while (sample_block->has(cursor_name) || std::ranges::contains(pagination_table->column_names, cursor_name)
           || select_rows_columns->contains(cursor_name))
        cursor_name += '_';
    *select_rows_columns += fmt::format(", any_to_yson_string(make_list({})) AS {}", pagination->key, backQuote(cursor_name));
    auto input_header = sample_block->cloneEmpty();
    input_header.insert({make_intrusive<DataTypeString>(), cursor_name});
    sample_block = std::make_shared<const Block>(std::move(input_header));
}

Chunk YTsaurusTableSourceDynamicTableSelect::readChunk()
{
    if (!json_row_format)
    {
        if (select_rows_columns)
            read_buffer = client->selectRows(cypress_path, *select_rows_columns, select_rows_options);
        else
            read_buffer = client->selectRows(cypress_path, sample_block->getColumnsWithTypeAndName(), select_rows_options);

        json_row_format = std::make_unique<JSONEachRowRowInputFormat>(
            *read_buffer.get(), sample_block, IRowInputFormat::Params({.max_block_size_rows = max_block_size}), format_settings, false);
    }

    return json_row_format->read();
}

Chunk YTsaurusTableSourceDynamicTableSelect::generate()
{
    if (!pagination)
        return readChunk();

    auto & page = *pagination;
    while (!isCancelled())
    {
        if (!json_row_format && !preparePage(page))
            break;
        auto chunk = readChunk();
        const auto rows = chunk.getNumRows();
        if (!rows)
        {
            json_row_format.reset();
            read_buffer.reset();
            if (!page.rows_left)
                continue;
            if (page.key.empty())
                throw Exception(ErrorCodes::INCORRECT_DATA, "Missing {} rows from YTsaurus tablet {}", page.rows_left, page.tablet_index);
            break;
        }
        if (rows > page.rows_left)
            throw Exception(ErrorCodes::INCORRECT_DATA, "YTsaurus page has {} more rows, expected at most {}", rows, page.rows_left);
        page.rows_left -= rows;
        if (page.key.empty())
        {
            page.tablets[page.tablet_index].begin += rows;
            return chunk;
        }
        if (!page.rows_left)
        {
            auto next_cursor = chunk.getColumns().back()->getDataAt(rows - 1);
            if (next_cursor.empty() || next_cursor == page.cursor)
                throw Exception(ErrorCodes::INCORRECT_DATA, "YTsaurus pagination cursor did not advance");
            page.cursor.assign(next_cursor);
        }
        chunk.erase(chunk.getNumColumns() - 1);
        return chunk;
    }
    return {};
}

YTsaurusTableSourceDynamicTableLookup::YTsaurusTableSourceDynamicTableLookup(
    YTsaurusClientPtr client_,
    const String & cypress_path_,
    const SharedHeader & sample_block_,
    const UInt64 & max_block_size_,
    bool format_skip_unknown_columns_,
    Block lookup_input_block_,
    size_t lookup_max_rows_per_query_,
    ThrottlerPtr lookup_throttler_,
    YTsaurusTableLockPtr table_lock_)
    : ISource(std::make_shared<const Block>(sample_block_->cloneEmpty()))
    , client(std::move(client_))
    , cypress_path(cypress_path_)
    , sample_block(sample_block_)
    , max_block_size(max_block_size_)
    , format_settings({.skip_unknown_fields = format_skip_unknown_columns_})
    , lookup_input_block(std::move(lookup_input_block_))
    , lookup_max_rows_per_query(lookup_max_rows_per_query_)
    , lookup_throttler(std::move(lookup_throttler_))
    , table_lock(table_lock_)
{
    format_settings.json.read_map_as_array_of_tuples = true;
    /// YTsaurus stores `timestamp`/`timestamp64` as raw ticks (microseconds for the mapped `DateTime64(6)`), not as
    /// Unix seconds, so an unquoted number must be read as the raw underlying value.
    format_settings.read_datetime_number_as_raw_value = true;
}

Chunk YTsaurusTableSourceDynamicTableLookup::generate()
{
    const size_t total_rows = lookup_input_block.rows();
    while (true)
    {
        if (!json_row_format)
        {
            const size_t chunk_rows = lookupChunkRows(total_rows, next_row, lookup_max_rows_per_query);
            if (!chunk_rows)
                return {};

            /// The payload of a single request is cut out lazily: `lookupRows` copies the (shallow) block into its
            /// request callback, so the slice does not have to outlive this call.
            const Block lookup_input_chunk = chunk_rows == total_rows
                ? lookup_input_block
                : lookup_input_block.cloneWithCutColumns(next_row, chunk_rows);
            read_buffer = client->lookupRows(cypress_path, lookup_input_chunk, lookup_throttler);
            next_row += chunk_rows;
            json_row_format = std::make_unique<JSONEachRowRowInputFormat>(
                *read_buffer.get(), sample_block, IRowInputFormat::Params({.max_block_size_rows = max_block_size}), format_settings, false);
        }

        auto chunk = json_row_format->read();
        if (chunk.hasRows())
            return chunk;

        /// The response for the current lookup request is exhausted, proceed to the next one.
        json_row_format.reset();
        read_buffer.reset();
    }
}


namespace
{

Pipe createPipeForStaticTable(
    YTsaurusClientPtr client,
    const String & cypress_path,
    const String & table_cypress_path,
    const YTsaurusTableSourceOptions & source_options,
    const SharedHeader & sample_block,
    UInt64 max_block_size,
    UInt64 max_streams)
{
    const YTsaurusSettings & settings = source_options.settings;
    auto rows_count = client->getTableNumberOfRows(cypress_path);

    size_t max_streams_allowed = max_streams ? std::min<size_t>(settings[YTsaurusSetting::max_streams], max_streams)
                                              : settings[YTsaurusSetting::max_streams];

    size_t pipes_num = max_streams_allowed;
    auto min_rows_for_spawn_stream = settings[YTsaurusSetting::min_rows_for_spawn_stream];
    if (min_rows_for_spawn_stream)
        pipes_num = std::min(max_streams_allowed, std::max<size_t>(1u, rows_count / min_rows_for_spawn_stream));

    size_t rows_batch_count = rows_count / pipes_num;
    Pipes pipes;

    LOG_DEBUG(::getLogger("YTsaurusSourceFactory"),
        "Will read static table {} with {} streams and rows {} in each",
        table_cypress_path, pipes_num, rows_batch_count);

    for (size_t i = 0; i < pipes_num; ++i)
    {
        size_t row_from = i * rows_batch_count;
        size_t row_to = (i + 1 == pipes_num) ? rows_count : (i + 1) * rows_batch_count;
        auto client_for_source = std::make_shared<YTsaurusClient>(*client);
        pipes.emplace_back(std::make_shared<YTsaurusTableSourceStaticTable>(
            client_for_source,
            cypress_path,
            std::make_pair(row_from, row_to),
            source_options,
            sample_block,
            max_block_size));
    }
    auto pipe = Pipe::unitePipes(std::move(pipes));
    pipe.resize(pipes_num);
    return pipe;
}

Pipe createPipeForDynamicTable(
    YTsaurusClientPtr client,
    const String & cypress_path,
    YTsaurusTableSourceOptions & source_options,
    const SharedHeader & sample_block,
    UInt64 max_block_size,
    YTsaurusClient::PaginationInfo * pagination_table)
{
    bool use_lookups = !source_options.settings[YTsaurusSetting::force_read_table]
                       && source_options.lookup_input_block.has_value();
    bool skip_unknown_columns = source_options.settings[YTsaurusSetting::skip_unknown_columns];

    if (use_lookups)
    {
        /// An empty key set must stay a no-op: no `lookup_rows` request is issued for it, so it consumes no
        /// throttler token either.
        const size_t lookup_rows = source_options.lookup_input_block->rows();
        if (!lookup_rows)
            return Pipe(std::make_shared<NullSource>(sample_block));

        const size_t lookup_max_rows_per_query = source_options.settings[YTsaurusSetting::lookup_max_rows_per_query];

        LOG_DEBUG(::getLogger("YTsaurusSourceFactory"),
        "Will read dynamic table {} in lookup mode with {} rows split by at most {} rows per request",
            cypress_path, lookup_rows, lookup_max_rows_per_query);

        /// A single source issues the lookup requests one by one, cutting each request payload out of the whole
        /// lookup input only right before the request: materializing one source (or one `Block`) per chunk would
        /// scale with the number of chunks when `lookup_max_rows_per_query` is small relative to the number of
        /// requested keys.
        return Pipe(std::make_shared<YTsaurusTableSourceDynamicTableLookup>(
            client,
            cypress_path,
            sample_block,
            max_block_size,
            skip_unknown_columns,
            std::move(*source_options.lookup_input_block),
            lookup_max_rows_per_query,
            source_options.lookup_throttler,
            source_options.table_lock));
    }
    else
    {
        LOG_DEBUG(::getLogger("YTsaurusSourceFactory"),
        "Will read dynamic table {} with select mode", cypress_path);

        return Pipe(std::make_shared<YTsaurusTableSourceDynamicTableSelect>(
            client,
            cypress_path,
            sample_block,
            max_block_size,
            skip_unknown_columns,
            source_options.select_rows_columns,
            YTsaurusSelectRowsOptions{
                .input_row_limit = source_options.settings[YTsaurusSetting::input_row_limit].valueOrNullopt(),
                .output_row_limit = source_options.settings[YTsaurusSetting::output_row_limit].valueOrNullopt()},
            source_options.settings[YTsaurusSetting::select_page_size],
            pagination_table,
            source_options.table_lock));
    }
}

}

Pipe YTsaurusSourceFactory::createPipe(
    YTsaurusClientPtr client,
    const String & table_cypress_path,
    YTsaurusTableSourceOptions source_options,
    const SharedHeader & sample_block,
    UInt64 max_block_size,
    UInt64 max_streams)
{
    if (table_cypress_path.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cypress path are empty for ytsarurus source factory.");

    const YTsaurusSettings & settings = source_options.settings;
    String cypress_path;

    if (settings[YTsaurusSetting::use_lock])
    {
        source_options.table_lock = std::make_shared<YTsaurusTableLock>(
            client, table_cypress_path, settings[YTsaurusSetting::transaction_timeout_ms].totalMilliseconds());
        cypress_path = source_options.table_lock->getNodePath();
    }
    else
    {
        cypress_path = table_cypress_path;
    }

    std::optional<YTsaurusClient::PaginationInfo> pagination;
    if (!source_options.lookup_input_block && settings[YTsaurusSetting::select_page_size])
    {
        pagination = client->getPaginationInfo(cypress_path);
        if (!source_options.table_lock && pagination->type == YTsaurusNodeType::DYNAMIC_TABLE)
            cypress_path = "#" + pagination->id;
    }

    if (settings[YTsaurusSetting::check_table_schema])
    {
        String reason;
        if (!client->checkSchemaCompatibility(cypress_path, sample_block, reason, source_options.check_types_allow_nullable))
            throw Exception(ErrorCodes::INCORRECT_DATA, "ClickHouse table schema doesn't match with yt table. Reason: {}", reason);
    }

    auto yt_node_type = pagination ? pagination->type : client->getNodeType(cypress_path);

    if (yt_node_type == YTsaurusNodeType::STATIC_TABLE)
        return createPipeForStaticTable(client, cypress_path, table_cypress_path, source_options, sample_block, max_block_size, max_streams);
    else if (yt_node_type == YTsaurusNodeType::DYNAMIC_TABLE)
        return createPipeForDynamicTable(
            client, cypress_path, source_options, sample_block, max_block_size, pagination ? &*pagination : nullptr);
    else
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Node {} has unsupported type.", cypress_path);
}

}
#endif
