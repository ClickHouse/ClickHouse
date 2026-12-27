#pragma once

#include <Functions/JSONPath/Generator/VisitorStatus.h>

namespace DB
{

/// Common state of the visitors. Each visitor also has:
///  - VisitorStatus visit(Element & element): applies the visitor to the document and mutates its state;
///  - VisitorStatus apply(Element & element) const: applies the visitor to the document without mutating its state;
///  - void reinitialize(): restores the initial state of the visitor for later use;
///  - void updateState().
template <typename JSONParser>
class IVisitor
{
public:
    [[nodiscard]] bool isExhausted() const { return is_exhausted; }

    void setExhausted(bool exhausted) { is_exhausted = exhausted; }

private:
    /**
     * This variable is for detecting whether a visitor's next visit will be able
     *  to yield a new item.
     */
    bool is_exhausted = false;
};

}
