#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <Interpreters/ActionsDAG.h>
#include <ranges>
#include <boost/dynamic_bitset.hpp>
#include <Core/Joins.h>
#include <Functions/IFunctionAdaptors.h>
#include <base/types.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

enum class JoinConditionOperator : UInt8
{
    And,
    Or,
    Equals,
    NotEquals,
    NullSafeEquals,
    Less,
    LessOrEquals,
    Greater,
    GreaterOrEquals,
    Unknown,
};

std::string_view toString(JoinConditionOperator op);

/// The operator for the same inequality with the operands exchanged: `a < b` <=> `b > a`.
JoinConditionOperator reverseInequalityOperator(JoinConditionOperator op);

/// BitSet is wrapper on top of boost::dynamic_bitset
/// which allows operations on bitsets of different sizes
class BitSet
{
private:
    using Base = boost::dynamic_bitset<>;

public:
    BitSet() = default;

    BitSet(size_t num_bits, UInt64 value) : bitset(num_bits, value) {}

    static BitSet fromUInt(std::unsigned_integral auto value)
    {
        using T = decltype(value);
        constexpr size_t num_bits = sizeof(T) * 8;
        return BitSet(num_bits, static_cast<UInt64>(value));
    }

    static BitSet allSet(size_t size)
    {
        Base bs(size);
        bs.set();
        return BitSet(std::move(bs));
    }

    BitSet & set(size_t pos, bool val = true)
    {
        if (pos >= bitset.size())
            bitset.resize(pos + 1);
        bitset.set(pos, val);
        return *this;
    }

    std::optional<size_t> getSingleBit() const;

    size_t count() const { return bitset.count(); }
    bool any() const { return bitset.any(); }
    bool none() const { return bitset.none(); }
    bool test(size_t pos) const { return pos < bitset.size() && bitset.test(pos); }

    BitSet & operator|=(const BitSet & rhs)
    {
        adjustSize(*this, rhs);
        bitset |= rhs.bitset;
        return *this;
    }

    friend bool operator ==(const BitSet & lhs, const BitSet & rhs)
    {
        adjustSize(lhs, rhs);
        return lhs.bitset == rhs.bitset;
    }

    friend BitSet operator &(const BitSet & lhs, const BitSet & rhs)
    {
        adjustSize(lhs, rhs);
        return BitSet(lhs.bitset & rhs.bitset);
    }

    friend BitSet operator |(const BitSet & lhs, const BitSet & rhs)
    {
        adjustSize(lhs, rhs);
        return BitSet(lhs.bitset | rhs.bitset);
    }

    /// Returns this & ~other (set difference).
    BitSet andNot(const BitSet & other) const
    {
        adjustSize(*this, other);
        return BitSet(bitset & ~other.bitset);
    }

    void shift(size_t pos)
    {
        if (pos == 0)
            return;
        bitset.resize(bitset.size() + pos);
        bitset <<= pos;
    }

    friend String toString(const BitSet & bitset);

    operator bool() const { return bitset.any(); } /// NOLINT

    class Iterator
    {
    public:
        using value_type = size_t;

        explicit Iterator(const Base & bitset_) : bitset(&bitset_), pos(bitset->find_first()) {}
        explicit Iterator() : bitset(nullptr), pos(Base::npos) {}
        bool operator !=(const Iterator & other) const { return pos != other.pos; }
        bool operator ==(const Iterator & other) const { return pos == other.pos; }
        value_type operator *() const { return pos; }
        Iterator & operator++() { chassert(bitset); pos = bitset->find_next(pos); return *this; }
    private:
        const Base * bitset;
        size_t pos;
    };

    Iterator begin() const { return Iterator(this->bitset); }
    Iterator end() const { return Iterator(); }

private:
    friend struct std::hash<BitSet>;

    friend bool isSubsetOf(const BitSet & lhs, const BitSet & rhs);
    friend bool areIntersecting(const BitSet & lhs, const BitSet & rhs);

    static void adjustSize(const BitSet & lhs, const BitSet & rhs)
    {
        auto max_size = std::max(lhs.bitset.size(), rhs.bitset.size());
        lhs.bitset.resize(max_size);
        rhs.bitset.resize(max_size);
    }

    size_t hashImpl() const;

    explicit BitSet(Base && base) : bitset(std::move(base)) {}

    mutable Base bitset;
};

String toString(const BitSet & bitset);

inline bool isSubsetOf(const BitSet & lhs, const BitSet & rhs)
{
    size_t common_size = std::min(lhs.bitset.size(), rhs.bitset.size());
    for (size_t i = 0; i < common_size; ++i)
        if (lhs.bitset[i] && !rhs.bitset[i])
            return false;
    for (size_t i = common_size; i < lhs.bitset.size(); ++i)
        if (lhs.bitset[i])
            return false;
    return true;
}

inline bool areIntersecting(const BitSet & lhs, const BitSet & rhs)
{
    if (lhs.bitset.size() < rhs.bitset.size())
        return areIntersecting(rhs, lhs);

    for (size_t i = 0; i < rhs.bitset.size(); ++i)
        if (lhs.bitset[i] && rhs.bitset[i])
            return true;

    return false;
}


class JoinActionRef;

class JoinExpressionActions
{
public:
    using NodeRawPtr = const ActionsDAG::Node *;
    using NodeToSourceMapping = std::unordered_map<NodeRawPtr, BitSet>;

    JoinExpressionActions();
    JoinExpressionActions(const Block & left_header, const Block & right_header);
    /// `error_code` is thrown when `actions_dag` does not match the headers.
    JoinExpressionActions(
        const Block & left_header, const Block & right_header, ActionsDAG && actions_dag, int error_code = ErrorCodes::LOGICAL_ERROR);
    /// `input_sides[i]` is the side of `actions_dag.getInputs()[i]`.
    JoinExpressionActions(
        const Block & left_header,
        const Block & right_header,
        ActionsDAG && actions_dag,
        const VectorWithMemoryTracking<JoinTableSide> & input_sides,
        int error_code = ErrorCodes::LOGICAL_ERROR);

    JoinExpressionActions clone(ActionsDAG::NodeMapping & node_map) const;

    [[nodiscard]] JoinActionRef findNode(const String & column_name, bool is_input = false, bool throw_if_not_found = true) const;
    JoinActionRef addInput(const String & column_name, const DataTypePtr & type, size_t source_relation);
    /// Same as `addInput` for a join of two inputs, but keeps the inputs in the order of the input headers:
    /// a left input goes after the last left one, a right input goes last.
    JoinActionRef addInputOfSide(const String & column_name, const DataTypePtr & type, JoinTableSide side);

    [[nodiscard]] std::shared_ptr<ActionsDAG> getActionsDAG() const;

    void resetNodeSources(NodeToSourceMapping expression_sources);
    void setNodeSources(const NodeToSourceMapping & expression_sources);
    std::pair<ActionsDAG, NodeToSourceMapping> detachActionsDAG();

    template <std::ranges::range Range>
    requires std::convertible_to<std::ranges::range_value_t<Range>, JoinActionRef>
    static ActionsDAG getSubDAG(Range && range)
    {
        auto nodes = std::ranges::to<std::vector>(range | std::views::transform([](const auto & action) { return action.getNode(); }));
        return ActionsDAG::cloneSubDAG(nodes, /* remove_aliases= */ false);
    }

    static ActionsDAG getSubDAG(const JoinActionRef & action);

    JoinExpressionActions(const JoinExpressionActions &) = delete;
    JoinExpressionActions & operator=(const JoinExpressionActions &) = delete;

    JoinExpressionActions(JoinExpressionActions &&) = default;
    JoinExpressionActions & operator=(JoinExpressionActions &&) = default;

    void swapExpressionSources();

private:
    friend class JoinActionRef;

    struct Data;
    explicit JoinExpressionActions(std::shared_ptr<Data> data_) : data(data_) {}

    std::shared_ptr<Data> data;
};

class JoinActionRef
{
public:
    using NodeRawPtr = JoinExpressionActions::NodeRawPtr;

    JoinActionRef(std::nullptr_t) : node_ptr(nullptr) {} /// NOLINT

    explicit JoinActionRef(NodeRawPtr node_, const JoinExpressionActions & expression_actions_);
    explicit JoinActionRef(NodeRawPtr node_, std::weak_ptr<JoinExpressionActions::Data> data_);

    class AddFunction
    {
    public:
        explicit AddFunction(JoinConditionOperator op);
        explicit AddFunction(FunctionOverloadResolverPtr function_ptr_);
        explicit AddFunction(std::shared_ptr<IFunction> function_);

        NodeRawPtr operator()(ActionsDAG & dag, std::vector<NodeRawPtr> nodes);
    private:
        FunctionOverloadResolverPtr function_ptr;
    };

    template <typename F>
    static JoinActionRef transform(const VectorWithMemoryTracking<JoinActionRef> & actions, F && func)
    {
        auto data_ptr = getData(actions);
        auto nodes = std::ranges::to<std::vector>(actions | std::views::transform([](const auto & action) { return action.getNode(); }));
        return JoinActionRef(func(getActionsDAG(*data_ptr), std::move(nodes)), data_ptr);
    }

    [[nodiscard]] NodeRawPtr getNode() const;

    [[nodiscard]] ColumnWithTypeAndName getColumn() const;
    [[nodiscard]] const String & getColumnName() const;
    [[nodiscard]] DataTypePtr getType() const;

    operator bool() const { return node_ptr != nullptr; } /// NOLINT

    [[nodiscard]] VectorWithMemoryTracking<JoinActionRef> getArguments(bool recursive = false) const;

    void setSourceRelations(const BitSet & source_relations) const;
    [[nodiscard]] const BitSet & getSourceRelations() const;
    [[nodiscard]] bool fromLeft() const;
    [[nodiscard]] bool fromRight() const;
    [[nodiscard]] bool fromNone() const;
    [[nodiscard]] bool isFromSameActions(const JoinActionRef & other) const;

    [[nodiscard]] bool isFunction(JoinConditionOperator op) const;
    [[nodiscard]] std::tuple<JoinConditionOperator, JoinActionRef, JoinActionRef> asBinaryPredicate() const;

    /// Follow alias chain to the underlying non-alias node.
    [[nodiscard]] JoinActionRef resolveAliases() const;

    [[nodiscard]] String dump() const;

    friend bool operator==(const JoinActionRef & left, const JoinActionRef & right) { return left.node_ptr == right.node_ptr; }
    friend struct std::hash<JoinActionRef>;

private:
    [[nodiscard]] std::shared_ptr<JoinExpressionActions::Data> getData() const;
    static std::shared_ptr<JoinExpressionActions::Data> getData(const VectorWithMemoryTracking<JoinActionRef> & actions);
    static ActionsDAG & getActionsDAG(JoinExpressionActions::Data & data_);

    NodeRawPtr node_ptr = nullptr;
    std::weak_ptr<JoinExpressionActions::Data> data = {};
};

}

template <> struct std::hash<DB::JoinActionRef>
{
    size_t operator()(const DB::JoinActionRef & ref) const { return std::hash<const DB::ActionsDAG::Node *>()(ref.node_ptr); }
};

template <> struct std::hash<DB::BitSet> { size_t operator()(const DB::BitSet & bs) const { return bs.hashImpl(); } };
