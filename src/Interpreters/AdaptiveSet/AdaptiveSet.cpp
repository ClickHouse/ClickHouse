#include <Interpreters/AdaptiveSet/AdaptiveSet.h>

#include <Columns/ColumnVector.h>
#include <Common/assert_cast.h>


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
    return std::visit([](const auto & form) { return form->size(); }, keys);
}

size_t AdaptiveSet::getTotalByteCount() const
{
    return std::visit([](const auto & form) { return form->getBufferSizeInBytes(); }, keys);
}

void AdaptiveSet::containsBatch(const ColumnRawPtrs & key_columns, std::span<UInt8> found) const
{
    std::visit([&]<typename Form>(const std::unique_ptr<Form> & form)
    {
        const ColumnPtr fingerprints = encoding.computeFingerprints(key_columns, found.size(), /*null_map=*/std::nullopt);
        const auto & data = assert_cast<const ColumnVector<typename Form::key_type> &>(*fingerprints).getData();
        form->containsBatch({data.data(), data.size()}, found);
    }, keys);
}

void AdaptiveSet::decode(MutableColumns & key_columns, const IColumn * distinct_fingerprints) const
{
    if (distinct_fingerprints)
    {
        encoding.decode(*distinct_fingerprints, key_columns);
        return;
    }

    std::visit([&]<typename Form>(const std::unique_ptr<Form> & form)
    {
        /// The decoded columns hold every key, so the fingerprints are read into one column as well.
        auto fingerprints = ColumnVector<typename Form::key_type>::create();
        form->appendKeysTo(fingerprints->getData());
        encoding.decode(*fingerprints, key_columns);
    }, keys);
}

}
