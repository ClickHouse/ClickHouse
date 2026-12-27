#pragma once

#include <Processors/ISimpleTransform.h>

namespace DB
{

/// Assigns the time attribute to the rows of a stream.
class AssignTimeAttributeTransform final : public ISimpleTransform
{
public:
    AssignTimeAttributeTransform(SharedHeader input_header_, const String & time_attribute_column_);

    [[nodiscard]] String getName() const override;
    static Block transformHeader(Block input_header, const String & time_attribute_column);

protected:
    void transform(Chunk & chunk) override;

private:
    const size_t time_attribute_column_position;
};

}
