#pragma once

#include <Functions/GatherUtils/Algorithms.h>
#include <Functions/GatherUtils/ArraySourceVisitor.h>
#include <Functions/GatherUtils/ArraySinkVisitor.h>
#include <Functions/GatherUtils/ValueSourceVisitor.h>
#include <Common/Exception.h>
#include <Common/typeid_cast.h>
#include <base/defines.h>
#include <base/demangle.h>

#include <typeinfo>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}


namespace GatherUtils
{

/// Base classes which selects template function implementation with concrete ArraySource or ArraySink
/// Derived classes should implement selectImpl for ArraySourceSelector and ArraySinkSelector,
///  selectSourceSink for ArraySinkSourceSelector and selectSourcePair for ArraySourcePairSelector

template <typename Base, typename Tuple, int index, typename ... Args>
void callSelectMemberFunctionWithTupleArgument(Tuple & tuple, Args && ... args)
{
    if constexpr (index == std::tuple_size_v<Tuple>)
        Base::selectImpl(args ...);
    else
        callSelectMemberFunctionWithTupleArgument<Base, Tuple, index + 1>(tuple, args ..., std::get<index>(tuple));
}

template <typename Base, typename Tuple, int index, typename ... Args>
void callSelectSource(bool is_const, bool is_nullable, Tuple & tuple, Args && ... args)
{
    if constexpr (index == std::tuple_size_v<Tuple>)
        Base::selectSource(is_const, is_nullable, args ...);
    else
        callSelectSource<Base, Tuple, index + 1>(is_const, is_nullable, tuple, args ..., std::get<index>(tuple));
}

template <typename Base, typename ... Args>
struct ArraySourceSelectorVisitor final : public ArraySourceVisitorImpl<ArraySourceSelectorVisitor<Base, Args ...>>
{
    explicit ArraySourceSelectorVisitor(IArraySource & source, Args && ... args) : packed_args(args ...), array_source(source) {}

    using Tuple = std::tuple<Args && ...>;

    template <typename Source>
    void visitImpl(Source & source)
    {
        callSelectSource<Base, Tuple, 0>(array_source.isConst(), array_source.isNullable(), packed_args, source);
    }

    Tuple packed_args;
    IArraySource & array_source;
};

template <typename Base>
struct ArraySourceSelector
{
    template <typename ... Args>
    static void select(IArraySource & source, Args && ... args)
    {
        /// ReplicatedSource follows the non-virtual iteration methods of its base source, so it must be dispatched to the algorithm
        /// with its concrete type. Only selectors that declare `supports_replicated_source = true` do that
        constexpr bool supports_replicated_source = requires { requires Base::supports_replicated_source; };
        if constexpr (!supports_replicated_source)
        {
            if (source.isReplicated())
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "{} does not support lazily replicated array sources", demangle(typeid(Base).name()));
        }

        ArraySourceSelectorVisitor<Base, Args ...> visitor(source, args ...);
        source.accept(visitor);
    }
};


template <typename Base, typename ... Args>
struct ArraySinkSelectorVisitor final : public ArraySinkVisitorImpl<ArraySinkSelectorVisitor<Base, Args ...>>
{
    explicit ArraySinkSelectorVisitor(Args && ... args) : packed_args(args ...) {}

    using Tuple = std::tuple<Args && ...>;

    template <typename Sink>
    void visitImpl(Sink & sink)
    {
        callSelectMemberFunctionWithTupleArgument<Base, Tuple, 0>(packed_args, sink);
    }

    Tuple packed_args;
};

template <typename Base>
struct ArraySinkSelector
{
    template <typename ... Args>
    static void select(IArraySink & sink, Args && ... args)
    {
        ArraySinkSelectorVisitor<Base, Args ...> visitor(args ...);
        sink.accept(visitor);
    }
};

template <typename Base>
struct ArraySourcePairSelector
{
    template <typename ... Args>
    static void select(IArraySource & first, IArraySource & second, Args && ... args)
    {
        ArraySourceSelector<Base>::select(first, second, args ...);
    }

    template <typename FirstSource, typename ... Args>
    static void selectSource(bool is_const, bool is_nullable, FirstSource && first, IArraySource & second, Args && ... args)
    {
        ArraySourceSelector<Base>::select(second, is_const, is_nullable, first, args ...);
    }

    template <typename SecondSource, typename FirstSource, typename ... Args>
    static void selectSource(bool is_second_const, bool is_second_nullable, SecondSource && second,
                             bool is_first_const, bool is_first_nullable, FirstSource && first, Args && ... args)
    {
        if constexpr (std::is_same_v<FirstSource, SecondSource>)
        {
            Base::selectSourcePair(is_first_const, is_first_nullable, first,
                                   is_second_const, is_second_nullable, second, args ...);
        }
    }
};

/// The sources are not the ones of the type of the sink.
[[noreturn]] inline NO_INLINE void throwUnexpectedSources(
    const std::type_info & selector, const std::type_info & expected_array_source, const std::type_info & expected_value_source,
    const IArraySource & array_source, const IValueSource & value_source)
{
    throw Exception(ErrorCodes::LOGICAL_ERROR,
        "{} expected {} and {}, or the constant sources of these types, but got {} and {}",
        demangle(selector.name()), demangle(expected_array_source.name()), demangle(expected_value_source.name()),
        demangle(typeid(array_source).name()), demangle(typeid(value_source).name()));
}

template <typename Base>
struct ArrayAndValueSourceSelectorBySink : public ArraySinkSelector<ArrayAndValueSourceSelectorBySink<Base>>
{
    template <typename Sink, typename ... Args>
    static void selectImpl(Sink && sink, IArraySource & array_source, IValueSource & value_source, Args && ... args)
    {
        using SinkType = typename std::decay_t<Sink>;
        using ArraySource = typename SinkType::CompatibleArraySource;
        using ValueSource = typename SinkType::CompatibleValueSource;

        const bool is_array_const = array_source.isConst();
        const bool is_value_const = value_source.isConst();

        /// A constant source is derived from the source of a full column.
        ArraySource * array = is_array_const
            ? typeid_cast<ConstSource<ArraySource> *>(&array_source)
            : typeid_cast<ArraySource *>(&array_source);
        ValueSource * value = is_value_const
            ? typeid_cast<ConstSource<ValueSource> *>(&value_source)
            : typeid_cast<ValueSource *>(&value_source);

        if (!array || !value)
            throwUnexpectedSources(typeid(Base), typeid(ArraySource), typeid(ValueSource), array_source, value_source);

        if (is_array_const && is_value_const)
            Base::selectArrayAndValueSourceBySink(
                static_cast<ConstSource<ArraySource> &>(*array), static_cast<ConstSource<ValueSource> &>(*value), sink, args ...);
        else if (is_array_const)
            Base::selectArrayAndValueSourceBySink(static_cast<ConstSource<ArraySource> &>(*array), *value, sink, args ...);
        else if (is_value_const)
            Base::selectArrayAndValueSourceBySink(*array, static_cast<ConstSource<ValueSource> &>(*value), sink, args ...);
        else
            Base::selectArrayAndValueSourceBySink(*array, *value, sink, args ...);
    }
};

}

}
