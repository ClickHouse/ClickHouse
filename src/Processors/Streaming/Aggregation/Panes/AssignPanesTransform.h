#pragma once

#include <Processors/ISimpleTransform.h>

#include <Core/Streaming/PaneGrid.h>

namespace DB
{

struct PaneStartColumn
{
    static constexpr const char * name = "__pane_start";
};

/// Appends the column __pane_start: the start of the pane of each row.
class AssignPanesTransform final : public ISimpleTransform
{
    void transform(Chunk & chunk) override;
    [[nodiscard]] String getName() const override;

public:
    AssignPanesTransform(SharedHeader input_header_, SharedHeader output_header_, const PaneGrid & grid_, const String & time_attribute_column_);

    static Block transformHeader(Block input_header);

private:
    const PaneGrid grid;
    const DataTypePtr time_attribute_type;
    const size_t time_attribute_position;
};

}
