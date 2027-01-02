#pragma once

#include <Functions/JSONPath/ASTs/ASTJSONPathRange.h>
#include <Functions/JSONPath/Generator/IVisitor.h>
#include <Functions/JSONPath/Generator/VisitorStatus.h>

namespace DB
{
template <typename JSONParser>
class VisitorJSONPathRange : public IVisitor<JSONParser>
{
public:
    explicit VisitorJSONPathRange(ASTPtr range_ast_) : range_ast(std::move(range_ast_)), range_ptr(range_ast->as<ASTJSONPathRange>())
    {
        current_range = 0;
        current_index = range_ptr->ranges[current_range].first;
    }

    [[nodiscard]] const char * getName() const { return "VisitorJSONPathRange"; }

    VisitorStatus apply(typename JSONParser::Element & element) const
    {
        typename JSONParser::Array array = element.getArray();
        element = array[current_index];
        return VisitorStatus::Ok;
    }

    VisitorStatus visit(typename JSONParser::Element & element)
    {
        if (!element.isArray())
        {
            this->setExhausted(true);
            return VisitorStatus::Error;
        }

        const auto & range = range_ptr->ranges[current_range];
        VisitorStatus status = {};
        if (current_index < element.getArray().size())
        {
            apply(element);
            status = VisitorStatus::Ok;
        }
        else
        {
            /// The rest of the current range is past the end of the array too
            current_index = range.second;
            status = VisitorStatus::Ignore;
        }

        if (current_index == range.second && current_range + 1 == range_ptr->ranges.size())
        {
            this->setExhausted(true);
        }

        return status;
    }

    void reinitialize()
    {
        current_range = 0;
        current_index = range_ptr->ranges[current_range].first;
        this->setExhausted(false);
    }

    void updateState()
    {
        if (current_index == range_ptr->ranges[current_range].second)
        {
            current_range++;
            current_index = range_ptr->ranges[current_range].first;
        }
        else
        {
            current_index++;
        }
    }

private:
    ASTPtr range_ast;
    ASTJSONPathRange * range_ptr;
    size_t current_range;
    UInt64 current_index;
};

}
