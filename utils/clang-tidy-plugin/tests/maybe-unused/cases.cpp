/// The fixtures of the checks of `[[maybe_unused]]` on a parameter: `clickhouse-maybe-unused-never-used` (`never`),
/// `clickhouse-maybe-unused-no-effect` (`effect`) and `clickhouse-maybe-unused-else-branch` (`else`).
/// A marker is on the line of the attribute. Its number is the lines from that line to the last line of the body.

#define ENABLED 1
#define DISABLED 0
/// As `assert`: another build leaves nothing of the argument.
#define KEEPS(argument) (void)(argument)
#define DROPS(argument) (void)0
/// Names a variable of the function that calls it.
#define NAMES_VALUE consume(value)

void consume(int);

namespace never_used
{

void emptyBody([[maybe_unused]] int value) {} // EXPECT: never 1

void severalLines([[maybe_unused]] int value) // EXPECT: never 4
{
    consume(1);
}

void attributeAfterTheName(int value [[maybe_unused]]) // EXPECT: never 3
{
}

struct Point
{
    int value;
};

/// The name after `.`, `->` and `::` is the name of a member.
int namesMembers([[maybe_unused]] int value, Point point, Point * pointer) // EXPECT: never 4
{
    return point.value + pointer->value + sizeof(Point::value);
}

struct Base
{
    virtual ~Base() = default;
    virtual void run(int value);
};

struct Derived : Base
{
    void run([[maybe_unused]] int value) override {} // EXPECT: never 1
};

void lambdas()
{
    auto plain = []([[maybe_unused]] int value) {}; // EXPECT: never 1
    auto generic = []([[maybe_unused]] auto value) {}; // EXPECT: never 1
    plain(1);
    generic(1);
}

template <typename T>
void functionTemplate([[maybe_unused]] T value) // EXPECT: never 3
{
}

/// Not in a branch this build has, and not in a branch it skips.
void inNoBranch([[maybe_unused]] int value) // EXPECT: never 10
{
#if ENABLED
    consume(1);
#elif DISABLED
    consume(2);
#else
    consume(3);
#endif
}

struct WithConstructor
{
    explicit WithConstructor([[maybe_unused]] int value) // EXPECT: never 4
        : field(0)
    {
    }

    int field;
};

void functionTryBlock([[maybe_unused]] int value) // EXPECT: never 7
try
{
}
catch (...)
{
}

/// A comment and a string do not name the parameter.
void inCommentAndString([[maybe_unused]] int value) // EXPECT: never 6
{
    /// consume(value);
    const char * text = "value";
    consume(*text);
}

/// The condition of an `#if` does not either.
void inConditionOfIf([[maybe_unused]] int value) // EXPECT: never 6
{
#if defined(value)
    consume(1);
#endif
}

/// Not reported: a branch that this build skips has the name.
void inSkippedBranch([[maybe_unused]] int value)
{
    consume(1);
#if DISABLED
    consume(value);
#endif
}

/// Not reported: the name is in the text, whatever it names there.
void shadowed([[maybe_unused]] int value)
{
    auto inner = [](int value) { consume(value); };
    inner(1);
}

/// Not reported: the macro drops its argument in this build and can keep it in another.
void droppedByMacro([[maybe_unused]] int value)
{
    DROPS(value);
}

/// Not reported: the macro names the parameter, which the text of the function does not show.
void namedByMacro([[maybe_unused]] int value)
{
    NAMES_VALUE;
}

/// Not reported: a macro that is defined in a branch that this build skips names the parameter.
void namedByMacroOfSkippedBranch([[maybe_unused]] int value)
{
    consume(1);
#if DISABLED
#    define CONSUMES_VALUE consume(value)
    CONSUMES_VALUE;
#    undef CONSUMES_VALUE
#endif
}

/// Not reported either: the copy of the lambda that an instantiation of the variable template makes,
/// where the branch is discarded and nothing names the parameter.
template <typename T>
auto named_by_macro_in_variable_template = []([[maybe_unused]] int value)
{
    if constexpr (sizeof(T) == 1)
        NAMES_VALUE;
};

}

namespace no_effect
{

void used([[maybe_unused]] int value) // EXPECT: effect 4
{
    consume(value);
}

void attributeAfterTheName(int value [[maybe_unused]]) // EXPECT: effect 4
{
    consume(value);
}

void spacesInTheAttribute([[ maybe_unused ]] int value) // EXPECT: effect 4
{
    consume(value);
}

void severalParameters(
    [[maybe_unused]] int first, // EXPECT: effect 6
    [[maybe_unused]] int second, // EXPECT: never 5
    int third)
{
    consume(first + third);
}

struct WithConstructor
{
    /// The initializer of a member.
    explicit WithConstructor([[maybe_unused]] int value) // EXPECT: effect 4
        : field(value)
    {
    }

    int field;
};

/// A constructor that `using` brings to a derived class is not written there.
struct InheritsConstructor : WithConstructor
{
    using WithConstructor::WithConstructor;
};

/// What follows the parameter list.
auto inReturnType([[maybe_unused]] int value) -> decltype(value) // EXPECT: effect 4
{
    return 0;
}

void inNoexcept([[maybe_unused]] int value) noexcept(noexcept(consume(value))) // EXPECT: effect 3
{
}

/// And the default argument of another parameter.
void inDefaultArgument([[maybe_unused]] int value, int size = sizeof(value)) // EXPECT: effect 4
{
    consume(size);
}

/// A capture that is written names the parameter.
void captured([[maybe_unused]] int value) // EXPECT: effect 5
{
    auto lambda = [value] {};
    lambda();
}

void inLambda([[maybe_unused]] int value) // EXPECT: effect 5
{
    auto lambda = [&] { consume(value); };
    lambda();
}

void functionTryBlock([[maybe_unused]] int value) // EXPECT: effect 8
try
{
    consume(value);
}
catch (...)
{
}

/// A branch of `if constexpr` that is discarded still names the parameter for the compiler. A function template,
/// a lambda that is not generic and a local class are checked once, as they are written.
template <typename T>
void inConstexprBranch([[maybe_unused]] int value) // EXPECT: effect 5
{
    if constexpr (sizeof(T) == 1)
        consume(value);
}

template <typename T>
void plainLambdaInTemplate()
{
    auto lambda = []([[maybe_unused]] int value) // EXPECT: effect 5
    {
        if constexpr (sizeof(T) == 1)
            consume(value);
    };
    lambda(1);
}

template <typename T>
void localClassInTemplate()
{
    struct Local
    {
        void run([[maybe_unused]] int value) // EXPECT: effect 5
        {
            if constexpr (sizeof(T) == 1)
                consume(value);
        }
    };
    Local().run(1);
}

/// So is a generic lambda that is in no template: it is the template.
void genericLambda()
{
    auto lambda = [](auto other, [[maybe_unused]] int value) // EXPECT: effect 5
    {
        if constexpr (sizeof(other) == 1)
            consume(value);
    };
    lambda(1, 2);
}

/// A generic lambda inside a template is checked again in every instantiation of the template, where a use can be
/// gone. Not reported as used, whatever the use is and whether or not it is under an `#if`.
template <typename T>
void genericLambdaInTemplate()
{
    auto in_branch = [](auto other, [[maybe_unused]] int value)
    {
        if constexpr (sizeof(T) == 1)
            consume(value);
        consume(other);
    };
    auto in_operand = [](auto other, [[maybe_unused]] int value)
    {
        char buffer[sizeof(value)];
        consume(other + sizeof(buffer));
    };
    auto with_template_parameters = []<typename U>(U other, [[maybe_unused]] int value)
    {
        if constexpr (sizeof(T) == 1)
            consume(value);
        consume(other);
    };
    auto always = [](auto other, [[maybe_unused]] int value)
    {
        consume(value + other);
    };
    auto under_if = [](auto other, [[maybe_unused]] int value)
    {
#if ENABLED
        if constexpr (sizeof(T) == 1)
            consume(value);
        consume(other);
#endif
    };

    /// Reported when nothing names the parameter.
    auto never = [](auto other, [[maybe_unused]] int value) // EXPECT: never 4
    {
        consume(other);
    };

    in_branch(1, 2);
    in_operand(1, 2);
    with_template_parameters(1, 2);
    always(1, 2);
    under_if(1, 2);
    never(1, 2);
}

/// Inside a template: in the initializer of a variable template, in a member of a class template, in another
/// generic lambda.
template <typename T>
auto variable_template = [](auto other, [[maybe_unused]] int value)
{
    if constexpr (sizeof(T) == 1)
        consume(value);
    consume(other);
};

template <typename T>
struct ClassTemplate
{
    void run()
    {
        auto lambda = [](auto other, [[maybe_unused]] int value)
        {
            if constexpr (sizeof(T) == 1)
                consume(value);
            consume(other);
        };
        lambda(1, 2);
    }

    /// A member template is not a lambda: it is checked once.
    template <typename U>
    void memberTemplate([[maybe_unused]] int value) // EXPECT: effect 5
    {
        if constexpr (sizeof(T) == sizeof(U))
            consume(value);
    }
};

void genericLambdaInGenericLambda()
{
    auto outer = [](auto first)
    {
        auto inner = [](auto other, [[maybe_unused]] int value)
        {
            if constexpr (sizeof(first) == 1)
                consume(value);
            consume(other);
        };
        inner(1, 2);
    };
    outer(1);
}

/// Not reported: an argument of a macro is the macro's to drop in another build.
void inMacro([[maybe_unused]] int value)
{
    KEEPS(value);
}

void inMacroAndOutside([[maybe_unused]] int value) // EXPECT: effect 5
{
    KEEPS(value);
    consume(value);
}

/// Not reported: used under an `#if` that holds a part of the body.
void underIf([[maybe_unused]] int value)
{
    consume(1);
#if ENABLED
    consume(value);
#endif
}

void underElse([[maybe_unused]] int value)
{
    consume(1);
#if DISABLED
    consume(2);
#else
    consume(value);
#endif
}

/// Not reported: the lambda refers to the parameter where its body does, not where the lambda begins.
void inLambdaUnderIf([[maybe_unused]] int value)
{
    consume(1);
#if ENABLED
    auto lambda = [&] { consume(value); };
    lambda();
#endif
}

void underIfAndOutside([[maybe_unused]] int value) // EXPECT: effect 7
{
#if ENABLED
    consume(value);
#endif
    consume(value);
}

/// Not reported: the function assigns to the parameter. The attribute also silences the report of a store that
/// nothing reads, and another build can have one.
void assignedTo([[maybe_unused]] int value)
{
    if (value > 1)
        value = 1;
#if ENABLED
    consume(value);
#endif
}

void assignedWithOperator([[maybe_unused]] int value)
{
    value += 1;
    consume(value);
}

void incremented([[maybe_unused]] int value)
{
    value++;
    consume(value);
}

void decrementedBefore([[maybe_unused]] int value)
{
    --value;
    consume(value);
}

void assignedInSkippedBranch([[maybe_unused]] int value)
{
    consume(value);
#if DISABLED
    value = 1;
#endif
}

void assignedPointer([[maybe_unused]] const int * value)
{
    consume(*value);
    value = nullptr;
}

void steppedPointer([[maybe_unused]] int * value)
{
    *value++ = 1;
}

/// A store to what a reference or a pointer refers to, to an object of a class, and to a parameter whose type
/// depends on a template parameter is not reported without the attribute.
void assignedThroughReference([[maybe_unused]] int & value) // EXPECT: effect 4
{
    value = 1;
}

void assignedThroughPointer([[maybe_unused]] int * value) // EXPECT: effect 4
{
    *value = 1;
}

void assignedObject([[maybe_unused]] WithConstructor value) // EXPECT: effect 4
{
    value = WithConstructor(1);
}

template <typename T>
void assignedOfDependentType([[maybe_unused]] T value) // EXPECT: effect 4
{
    value = T();
}

/// A declaration without a body: the attribute does not pass to the definition.
void declared([[maybe_unused]] int value); // EXPECT: effect 1

struct Interface
{
    virtual ~Interface() = default;
    virtual void pure([[maybe_unused]] int value) = 0; // EXPECT: effect 1
    void member([[maybe_unused]] int value); // EXPECT: effect 1
    Interface & operator=([[maybe_unused]] const Interface & other) = default; // EXPECT: effect 1
    Interface([[maybe_unused]] const Interface & other) = delete; // EXPECT: effect 1
};

/// The same when the compiler has made a body for a defaulted function.
struct Defaulted
{
    Defaulted() = default;
    Defaulted([[maybe_unused]] const Defaulted & other) = default; // EXPECT: effect 1
};

/// A parameter without a name.
void withoutName([[maybe_unused]] int) {} // EXPECT: effect 1
void withoutNameDeclared([[maybe_unused]] int); // EXPECT: effect 1

}

namespace else_branch
{

void noElse([[maybe_unused]] int value) // EXPECT: else 6
{
#if ENABLED
    consume(value);
#endif
}

void noElseInSkippedBranch([[maybe_unused]] int value) // EXPECT: else 6
{
#if DISABLED
    consume(value);
#endif
}

void elseWithoutTheName([[maybe_unused]] int value) // EXPECT: else 8
{
#if ENABLED
    consume(value);
#else
    consume(1);
#endif
}

void ifWithoutTheName([[maybe_unused]] int value) // EXPECT: else 8
{
#ifdef UNDEFINED
    consume(1);
#else
    consume(value);
#endif
}

void elifWithoutTheNameAndNoElse([[maybe_unused]] int value) // EXPECT: else 8
{
#if ENABLED
    consume(value);
#elif DISABLED
    consume(1);
#endif
}

void everyBranchAndNoElse([[maybe_unused]] int value) // EXPECT: else 8
{
#if ENABLED
    consume(value);
#elif DISABLED
    consume(value + 1);
#endif
}

/// A comment is not code outside the `#if`.
void comments([[maybe_unused]] int value) // EXPECT: else 8
{
    /// Before.
#ifndef UNDEFINED
    consume(value);
#endif
    /* After. */
}

void lambda()
{
    auto body = []([[maybe_unused]] int value) // EXPECT: else 6
    {
#if ENABLED
        consume(value);
#endif
    };
    body(1);
}

/// The nested `#if` changes nothing when its branch has the name by itself.
void nestedAndByItself([[maybe_unused]] int value) // EXPECT: else 9
{
#if ENABLED
    consume(value);
#    if DISABLED
    consume(value + 1);
#    endif
#endif
}

/// Not reported: every branch has the name.
void everyBranch([[maybe_unused]] int value)
{
#if ENABLED
    consume(value);
#else
    consume(value + 1);
#endif
}

/// Not reported: a branch has the name only in an `#if` nested in it.
void nested([[maybe_unused]] int value)
{
#if ENABLED
#    if DISABLED
    consume(value);
#    endif
#else
    consume(1);
#endif
}

void nestedAndAnotherBranch([[maybe_unused]] int value)
{
#if ENABLED
#    if DISABLED
    consume(value);
#    endif
#else
    consume(value);
#endif
}

/// Not reported: the `#if` holds a part of the body.
void codeAfterIf([[maybe_unused]] int value)
{
#if ENABLED
    consume(value);
#endif
    consume(1);
}

void twoIfs([[maybe_unused]] int value)
{
#if ENABLED
    consume(value);
#endif
#if DISABLED
    consume(1);
#endif
}

/// Not reported: the body is not a block.
void functionTryBlock([[maybe_unused]] int value)
try
{
#if ENABLED
    consume(value);
#endif
}
catch (...)
{
}

struct WithConstructor
{
    /// The initializers are outside the `#if`.
    explicit WithConstructor([[maybe_unused]] int value) // EXPECT: effect 7
        : field(value)
    {
#if ENABLED
        consume(value);
#endif
    }

    int field;
};

/// Not reported: the `#if` holds an initializer, not the body.
struct WithConditionalInitializer
{
    explicit WithConditionalInitializer([[maybe_unused]] int value)
#if ENABLED
        : field(value)
#endif
    {
    }

    int field = 0;
};

/// Not reported: the name is outside the `#if`, whatever it names there.
struct WithMemberOfTheSameName
{
    explicit WithMemberOfTheSameName([[maybe_unused]] int value)
        : value(0)
    {
#if ENABLED
        consume(value);
#endif
    }

    int value;
};

/// Not reported: this build refers to the parameter only in an argument of a macro, which another build
/// that has the branch can drop.
void inMacroUnderIf([[maybe_unused]] int value)
{
#if ENABLED
    KEEPS(value);
#endif
}

/// Not reported: the function assigns to the parameter.
void assignedUnderIf([[maybe_unused]] int value)
{
#if ENABLED
    value = 1;
    consume(value);
#endif
}

/// Not reported: the text does not show which branch the macro names the parameter in.
void namedByMacroUnderIf([[maybe_unused]] int value)
{
#if ENABLED
    NAMES_VALUE;
#else
    consume(1);
#endif
}

}

namespace not_judged
{

/// The attribute that a macro writes, and another attribute.
#define MAYBE_UNUSED [[maybe_unused]]
void attributeFromMacro(MAYBE_UNUSED int value) {}
void gnuAttribute(__attribute__((unused)) int value) {}
void gnuAttributeInBrackets([[gnu::unused]] int value) {}

/// The function that a macro writes.
#define BODY {}
void bodyFromMacro([[maybe_unused]] int value) BODY

#define DEFINE_FUNCTION(name) void name([[maybe_unused]] int value) {}
DEFINE_FUNCTION(wholeFromMacro)

/// The function ends inside an `#if`.
void endsInsideIf([[maybe_unused]] int value)
#if ENABLED
{
}
#else
{
    consume(value);
}
#endif

/// Only some builds declare the parameter.
void conditionalParameter(
#if ENABLED
    [[maybe_unused]] int value,
#endif
    int other)
{
    consume(other);
}

/// The text of the body is in another file.
void includesBody([[maybe_unused]] int value)
{
#include "pieces/names-value.inc"
}

void includesBodyInSkippedBranch([[maybe_unused]] int value)
{
    consume(1);
#if DISABLED
#    include "pieces/names-value.inc"
#endif
}

/// Not a parameter of a function.
void variables()
{
    [[maybe_unused]] int value = 1;
    [[maybe_unused]] auto lambda = [] {};
}

void (*pointer_to_function)([[maybe_unused]] int value) = nullptr;
using Function = void([[maybe_unused]] int value);

}

/// The instantiations of the templates above. A check looks at a template as it is written, not at them.
void instantiate()
{
    never_used::functionTemplate<int>(1);
    never_used::named_by_macro_in_variable_template<int>(1);
    no_effect::InheritsConstructor inherits(1);
    consume(inherits.field);
    no_effect::assignedOfDependentType(1);
    no_effect::Defaulted defaulted;
    no_effect::Defaulted copy(defaulted);
    consume(sizeof(copy));
    no_effect::inConstexprBranch<int>(1);
    no_effect::inConstexprBranch<char>(1);
    no_effect::plainLambdaInTemplate<int>();
    no_effect::localClassInTemplate<int>();
    no_effect::genericLambdaInTemplate<int>();
    no_effect::genericLambdaInTemplate<char>();
    no_effect::variable_template<int>(1, 2);
    no_effect::variable_template<char>(1, 2);
    no_effect::ClassTemplate<int>().run();
    no_effect::ClassTemplate<char>().run();
    no_effect::ClassTemplate<int>().memberTemplate<int>(1);
    no_effect::ClassTemplate<int>().memberTemplate<char>(1);
    no_effect::genericLambdaInGenericLambda();
}
