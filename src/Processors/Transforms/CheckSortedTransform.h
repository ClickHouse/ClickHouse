#pragma once
#include <Processors/ISimpleTransform.h>
#include <Core/SortDescription.h>
#include <Columns/IColumn_fwd.h>

namespace DB
{
/// Streams checks that flow of blocks is sorted in the sort_description order
/// Othrewise throws exception in readImpl function.
class CheckSortedTransform final : public ISimpleTransform
{
public:
    CheckSortedTransform(SharedHeader header, const PositionalSortDescription & sort_description);

    String getName() const override { return "CheckSortedTransform"; }
    void setDescription(const String & str) { description = str; }

protected:
    void transform(Chunk & chunk) override;

private:
    PositionalSortDescription sort_description_map;
    Columns last_row;
    String description;
    size_t chunk_num = 0;
    size_t rows_read = 0;
};
}
