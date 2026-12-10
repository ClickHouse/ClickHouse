#include <Interpreters/AdaptiveSet/AdaptiveSet.h>

#include <Columns/ColumnString.h>
#include <Columns/ColumnVector.h>
#include <Core/Defines.h>
#include <Interpreters/DiskSet/Builder.h>
#include <Interpreters/DiskSet/DiskSet.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>


namespace DB
{

AdaptiveSet::AdaptiveSet(FingerprintEncoding encoding_, AdaptiveSetKeys keys_)
    : encoding(std::move(encoding_))
    , keys(std::move(keys_))
{
}

AdaptiveSet::~AdaptiveSet() = default;

size_t AdaptiveSet::getTotalRowCount() const
{
    if (const auto * keys_on_disk = std::get_if<KeysOnDisk>(&keys))
        return (*keys_on_disk)->getTotalRowCount();
    return std::visit([](const auto & form) { return form->size(); }, std::get<KeysInMemory>(keys));
}

size_t AdaptiveSet::getTotalByteCount() const
{
    if (const auto * keys_on_disk = std::get_if<KeysOnDisk>(&keys))
        return (*keys_on_disk)->getTotalByteCount();
    return std::visit([](const auto & form) { return form->getBufferSizeInBytes(); }, std::get<KeysInMemory>(keys));
}

size_t AdaptiveSet::allocatedBytes() const
{
    return std::visit([](const auto & form) -> size_t
    {
        if constexpr (requires { form->allocatedBytes(); })
            return form->allocatedBytes();
        else
            return form->getBufferSizeInBytes();
    }, std::get<KeysInMemory>(keys));
}

void AdaptiveSet::containsBatch(const ColumnRawPtrs & key_columns, std::span<UInt8> found) const
{
    if (const auto * keys_on_disk = std::get_if<KeysOnDisk>(&keys))
    {
        const ColumnPtr fingerprints = encoding.computeFingerprints(key_columns, found.size(), /*null_map=*/nullptr);
        (*keys_on_disk)->containsBatch(*fingerprints, found);
        return;
    }

    std::visit([&]<typename Form>(const std::unique_ptr<Form> & form)
    {
        /// The filter of the tags of the long strings settles most strings that are not keys before their
        /// SipHash.
        if constexpr (is_tagged_strings<Form>)
        {
            if (const auto * strings = typeid_cast<const ColumnString *>(key_columns.front()))
            {
                encoding.containsStrings(
                    *form->tag_filter,
                    *strings,
                    found,
                    [&](std::span<const UInt128> fingerprints, std::span<UInt8> block_found)
                    { form->table->containsBatch(fingerprints, block_found); });
                return;
            }
        }

        const ColumnPtr fingerprints = encoding.computeFingerprints(key_columns, found.size(), /*null_map=*/nullptr);
        const auto & data = assert_cast<const ColumnVector<typename Form::key_type> &>(*fingerprints).getData();
        form->containsBatch({data.data(), data.size()}, found);
    }, std::get<KeysInMemory>(keys));
}

template <typename Consume>
void AdaptiveSet::readFingerprints(size_t max_rows, Consume && consume) const
{
    chassert(isInMemory());
    std::visit([&]<typename Form>(const std::unique_ptr<Form> & form)
    {
        using Key = typename Form::key_type;
        auto column = ColumnVector<Key>::create();
        form->forEachValue([&](Key key)
        {
            column->getData().push_back(key);
            if (column->size() == max_rows)
                consume(std::exchange(column, ColumnVector<Key>::create()));
        });
        if (!column->empty())
            consume(std::move(column));
    }, std::get<KeysInMemory>(keys));
}

void AdaptiveSet::decode(MutableColumns & key_columns) const
{
    readFingerprints(DEFAULT_BLOCK_SIZE, [&](ColumnPtr fingerprints) { encoding.decode(*fingerprints, key_columns); });
}

std::unique_ptr<AdaptiveSet> AdaptiveSet::spill(DiskSetBuilder & builder, size_t max_rows) const
{
    readFingerprints(max_rows, [&](ColumnPtr fingerprints) { builder.add(std::move(fingerprints)); });
    return std::make_unique<AdaptiveSet>(encoding, builder.finish());
}

}
