#include <Core/NamesAndTypes.h>

#include <Core/Types.h>


#include <Dictionaries/DictionaryHelpers.h>
#include <Dictionaries/DictionarySource.h>
#include <Processors/ISource.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int NO_SUCH_COLUMN_IN_TABLE;
}

class DictionarySource : public ISource
{
public:

    explicit DictionarySource(std::shared_ptr<DictionarySourceCoordinator> coordinator_)
        : ISource(coordinator_->getHeader()), coordinator(std::move(coordinator_))
    {
    }

private:
    String getName() const override { return "DictionarySource"; }

    Chunk generate() override
    {
        ColumnsWithTypeAndName key_columns_to_read;
        ColumnsWithTypeAndName data_columns;

        size_t block_number = 0;
        if (!coordinator->getKeyColumnsNextRangeToRead(key_columns_to_read, data_columns, block_number))
            return {};

        const auto & header = coordinator->getHeader();

        Columns key_columns;
        DataTypes key_types;

        key_columns.reserve(key_columns_to_read.size());
        key_types.reserve(key_columns_to_read.size());

        UnorderedMapWithMemoryTracking<std::string_view, ColumnPtr> name_to_column;

        for (const auto & key_column_to_read : key_columns_to_read)
        {
            key_columns.emplace_back(key_column_to_read.column);
            key_types.emplace_back(key_column_to_read.type);

            if (header->has(key_column_to_read.name))
                name_to_column.emplace(key_column_to_read.name, key_column_to_read.column);
        }

        for (const auto & data_column : data_columns)
        {
            if (header->has(data_column.name))
                name_to_column.emplace(data_column.name, data_column.column);
        }

        const auto & attributes_names_to_read = coordinator->getAttributesNamesToRead();
        const auto & attributes_types_to_read = coordinator->getAttributesTypesToRead();
        const auto & attributes_default_values_columns = coordinator->getAttributesDefaultValuesColumns();

        const auto & read_columns_func = coordinator->getReadColumnsFunc();
        auto attributes_columns = read_columns_func(
            attributes_names_to_read,
            attributes_types_to_read,
            key_columns,
            key_types,
            attributes_default_values_columns);

        for (size_t i = 0; i < attributes_names_to_read.size(); ++i)
        {
            const auto & attribute_name = attributes_names_to_read[i];
            name_to_column.emplace(attribute_name, attributes_columns[i]);
        }

        Columns result_columns;
        result_columns.reserve(header->columns());

        for (const auto & column_with_type : *header)
        {
            const auto & header_name = column_with_type.name;
            auto it = name_to_column.find(header_name);
            if (it == name_to_column.end())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Column name {} not found in result columns", header_name);

            result_columns.emplace_back(it->second);
        }

        size_t rows_size = result_columns[0]->size();
        Chunk chunk(result_columns, rows_size);
        chunk.getChunkInfos().add(std::make_shared<DictionaryBlockNumber>(block_number));
        return chunk;
    }

    std::shared_ptr<DictionarySourceCoordinator> coordinator;
};

bool DictionarySourceCoordinator::getKeyColumnsNextRangeToRead(ColumnsWithTypeAndName & key_columns, ColumnsWithTypeAndName & data_columns, size_t & block_number)
{
    if (read_keys_func)
    {
        while (true)
        {
            block_number = parallel_read_block_index++;
            if (block_number >= num_key_blocks)
                return false;
            key_columns = read_keys_func(block_number);
            if (!key_columns.front().column->empty())
                return true;
        }
    }

    size_t read_block_index = parallel_read_block_index++;
    block_number = read_block_index;

    size_t start = max_block_size * read_block_index;
    size_t end = max_block_size * (read_block_index + 1);

    size_t keys_size = getKeysSize();

    if (start >= keys_size)
        return false;

    end = std::min(end, keys_size);
    size_t length = end - start;

    key_columns = cutColumns(key_columns_with_type, start, length);
    if (has_serialized_keys)
    {
        auto deserialized_key_columns = deserializeColumnsWithTypeAndNameFromKeys(dictionary->getStructure(), serialized_keys, start, end);
        key_columns.insert(
            key_columns.begin(),
            std::make_move_iterator(deserialized_key_columns.begin()),
            std::make_move_iterator(deserialized_key_columns.end()));
    }

    data_columns = cutColumns(data_columns_with_type, start, length);

    return true;
}

void DictionarySourceCoordinator::setSerializedKeys(PaddedPODArray<std::string_view> && serialized_keys_)
{
    serialized_keys = std::move(serialized_keys_);
    has_serialized_keys = true;
}

void DictionarySourceCoordinator::setKeysPerBlock(size_t num_blocks_, ReadKeysFunc read_keys_func_)
{
    chassert(key_columns_with_type.empty() && data_columns_with_type.empty() && !has_serialized_keys);
    num_key_blocks = num_blocks_;
    read_keys_func = std::move(read_keys_func_);
}

size_t DictionarySourceCoordinator::getKeysSize() const
{
    if (has_serialized_keys)
        return serialized_keys.size();

    return key_columns_with_type.empty() ? 0 : key_columns_with_type[0].column->size();
}

void DictionarySourceCoordinator::initialize(const Names & column_names)
{
    ColumnsWithTypeAndName columns_with_type;

    const auto & dictionary_structure = dictionary->getStructure();

    for (const auto & column_name : column_names)
    {
        ColumnWithTypeAndName column_with_type;
        column_with_type.name = column_name;

        auto it = dictionary_structure.attribute_name_to_index.find(column_name);
        if (it == dictionary_structure.attribute_name_to_index.end())
        {
            if (dictionary_structure.id.has_value() && column_name == dictionary_structure.id->name)
            {
                column_with_type.type = std::make_shared<DataTypeUInt64>();
            }
            else if (dictionary_structure.range_min.has_value() && column_name == dictionary_structure.range_min->name)
            {
                column_with_type.type = dictionary_structure.range_min->type;
            }
            else if (dictionary_structure.range_max.has_value() && column_name == dictionary_structure.range_max->name)
            {
                column_with_type.type = dictionary_structure.range_max->type;
            }
            else if (dictionary_structure.key.has_value())
            {
                const auto & dictionary_key_attributes = *dictionary_structure.key;
                for (const auto & attribute : dictionary_key_attributes)
                {
                    if (column_name == attribute.name)
                    {
                        column_with_type.type = attribute.type;
                        break;
                    }
                }
            }
        }
        else
        {
            const auto & attribute = dictionary_structure.attributes[it->second];
            attributes_names_to_read.emplace_back(attribute.name);
            attributes_types_to_read.emplace_back(attribute.type);
            attributes_default_values_columns.emplace_back(nullptr);

            column_with_type.type = attribute.type;
        }

        if (!column_with_type.type)
            throw Exception(ErrorCodes::NO_SUCH_COLUMN_IN_TABLE, "No such column name {} in dictionary {}",
                column_name,
                dictionary->getDictionaryID().getNameForLogs());

        column_with_type.column = column_with_type.type->createColumn();
        columns_with_type.emplace_back(std::move(column_with_type));
    }

    header = std::make_shared<const Block>(Block(std::move(columns_with_type)));
}

ColumnsWithTypeAndName
DictionarySourceCoordinator::cutColumns(const ColumnsWithTypeAndName & columns_with_type, size_t start, size_t length)
{
    ColumnsWithTypeAndName result;
    result.reserve(columns_with_type.size());

    for (const auto & column_with_type : columns_with_type)
    {
        ColumnWithTypeAndName result_column_with_type;

        result_column_with_type.column = column_with_type.column->cut(start, length);
        result_column_with_type.type = column_with_type.type;
        result_column_with_type.name = column_with_type.name;

        result.emplace_back(std::move(result_column_with_type));
    }

    return result;
}

Pipe DictionarySourceCoordinator::read(size_t num_streams)
{
    /// Limit the number of streams to the number of data blocks,
    /// because creating more streams is useless and may cause excessive memory usage.
    if (read_keys_func)
        num_streams = std::min(num_streams, std::max<size_t>(1, num_key_blocks));
    else if ((has_serialized_keys || !key_columns_with_type.empty()) && max_block_size > 0)
    {
        size_t keys_size = getKeysSize();
        size_t num_blocks = (keys_size + max_block_size - 1) / max_block_size;
        num_streams = std::min(num_streams, std::max<size_t>(1, num_blocks));
    }

    Pipes pipes;
    pipes.reserve(num_streams);

    auto coordinator = shared_from_this();

    for (size_t i = 0; i < num_streams; ++i)
    {
        auto source = std::make_shared<DictionarySource>(coordinator);
        pipes.emplace_back(Pipe(std::move(source)));
    }

    return Pipe::unitePipes(std::move(pipes));
}

}
