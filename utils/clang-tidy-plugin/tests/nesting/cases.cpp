// Fixtures for the checks clickhouse-early-exit-else, clickhouse-early-exit-tail and clickhouse-early-exit-trailing.
// The four checks of `NestingChecks.cpp` run on the fixtures of this directory together.
//
// A line that must get a finding ends with a marker:
//   EXPECT: <check> <lines>
// <check> is `else` (the `else` always leaves), `tail` (an `if` without `else` ends a function or loop body),
// `trailing` (only a plain exit follows an `if` without `else`) or `depth` (the statement is nested too deep).
// <lines> is the span the check states in its note: from the line of the `if` to the last line of its shape,
// and 1 for `depth`.
// A case without a marker must stay silent.
//
// The block under `if` is gated by its lines, braces included: 10 in this directory, which its `.clang-tidy` sets.

#include <coroutine>
#include <initializer_list>

void a1();
void a2();
void a3();
void a4();
void a5();
void a6();
void a7();
void a8();
int a9();
void finish();
void note(const char *);
[[noreturn]] void fail();

struct X
{
    bool ok;
};

struct Xs
{
    X * begin();
    X * end();
    bool good();
    bool next();
};

struct Lock
{
    Lock();
    ~Lock();
};

struct Res
{
    explicit operator bool() const;
    bool ok() const;
};

Res find();
void use(const Res &);

struct Text
{
    Text(const char *);
    ~Text();
};

Text makeText();

struct Pair
{
    Text first;
    Text second;
};

Pair makePair();

template <typename T>
T make();
void useText(const Text &);
int measure(const Text &);
[[noreturn]] void failWith(const Text &);

struct Error
{
    explicit Error(const char *);
    explicit Error(const Text &);
};

template <typename Function>
struct Guard
{
    explicit Guard(Function) {}
    ~Guard() {}
};

// As in base/base/scope_guard.h: the argument becomes the body of a lambda.
#define SCOPE_EXIT(...) const Guard scope_exit_guard([&] { __VA_ARGS__; })

// As DECLARE_MULTITARGET_CODE in src/Common/TargetSpecific.h: the argument is repeated once per target.
#define DECLARE_TARGET_CODE(...) \
    namespace TargetA \
    { \
    __VA_ARGS__ \
    } \
    namespace TargetB \
    { \
    __VA_ARGS__ \
    }

#define HAVE_ELSE 1

#define WHEN_OR_RETURN(cond, ...) \
    if (cond) \
        __VA_ARGS__ \
    else \
        return;

struct Task
{
    struct promise_type
    {
        Task get_return_object();
        std::suspend_never initial_suspend() noexcept;
        std::suspend_never final_suspend() noexcept;
        void return_void();
        void unhandled_exception();
    };
};

struct Awaitable
{
    bool await_ready();
    void await_suspend(std::coroutine_handle<>);
    void await_resume();
};

Awaitable wait8();

enum class Kind
{
    One,
    Two,
};

#define RUN_OR_RETURN(cond) \
    if (cond) \
    { \
        a1(); \
        a2(); \
        a3(); \
        a4(); \
        a5(); \
        a6(); \
        a7(); \
        a8(); \
    } \
    else \
        return;

// ---------------------------------------------------------------------------------------------
// `else`: the `else` always leaves, the block under `if` continues
// ---------------------------------------------------------------------------------------------

void elseReturns(bool ok)
{
    if (ok) // EXPECT: else 13
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        a8();
    }
    else
        return;
}

void elseLogsThenReturns(bool ok)
{
    if (ok) // EXPECT: else 16
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        a8();
    }
    else
    {
        note("not ok");
        return; // nothing to do
    }
}

void elseContinues(Xs & xs)
{
    for (auto & x : xs)
    {
        if (x.ok) // EXPECT: else 15
        {
            a1();
            a2();
            a3();
            a4();
            a5();
            a6();
            a7();
            a8();
        }
        else
        {
            continue;
        }
    }
}

void elseThrows(bool ok)
{
    if (ok) // EXPECT: else 15
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        a8();
    }
    else
    {
        throw Error("no");
    }
}

Task elseCoReturns(bool ok)
{
    if (ok) // EXPECT: else 15
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        co_await wait8();
    }
    else
    {
        co_return;
    }
}

void elseBreaksInDoWhile(Xs & xs)
{
    do
    {
        if (xs.good()) // EXPECT: else 13
        {
            a1();
            a2();
            a3();
            a4();
            a5();
            a6();
            a7();
            a8();
        }
        else
            break;
    } while (xs.next());
}

void elseReturnsInLambda()
{
    auto f = [&](X * x)
    {
        if (x) // EXPECT: else 13
        {
            a1();
            a2();
            a3();
            a4();
            a5();
            a6();
            a7();
            a8();
        }
        else
            return;
    };
    f(nullptr);
}

// A call that never returns is an exit: visible in the AST, invisible to a syntax-only rule.
void elseCallsNoReturn(bool ok)
{
    if (ok) // EXPECT: else 15
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        a8();
    }
    else
    {
        fail();
    }
}

void elseCallsBuiltinUnreachable(bool ok)
{
    if (ok) // EXPECT: else 15
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        a8();
    }
    else
    {
        __builtin_unreachable();
    }
}

// The operand of `throw` builds a temporary: the statement is wrapped in an implicit node.
void elseThrowsWithTemporary(bool ok)
{
    if (ok) // EXPECT: else 15
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        a8();
    }
    else
    {
        throw Error(Text("no"));
    }
}

void elseCallsNoReturnWithTemporary(bool ok)
{
    if (ok) // EXPECT: else 15
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        a8();
    }
    else
    {
        failWith(Text("no"));
    }
}

// The `else` leaves on every path through a nested `if`/`else`.
int elseLeavesOnEveryPath(bool ok, bool hard)
{
    if (ok) // EXPECT: else 18
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        a8();
    }
    else
    {
        if (hard)
            throw Error("hard");
        else
            return -1;
    }
    return 1;
}

// A declaration in the condition, and the `if` ends its scope: hoisting it changes nothing.
void conditionDeclaresAndIfIsLast()
{
    if (auto x = find()) // EXPECT: else 15
    {
        use(x);
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        a8();
    }
    else
    {
        return;
    }
}

void initStatementAndIfIsLast()
{
    if (auto x = find(); x.ok()) // EXPECT: else 15
    {
        use(x);
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        a8();
    }
    else
    {
        return;
    }
}

// An object with a destructor declared in the block, and the `if` ends its scope.
void blockHoldsLockAndIfIsLast(bool ok)
{
    if (ok) // EXPECT: else 15
    {
        Lock lock;
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
    }
    else
    {
        return;
    }
}

// A trivially destructible local in the block, and something follows: un-nesting changes no destructor order.
void blockHoldsPlainLocalAndCodeFollows(bool ok)
{
    if (ok) // EXPECT: else 15
    {
        int n = a9();
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        note(n ? "some" : "none");
    }
    else
    {
        return;
    }
    finish();
}

// A reference to an object that lives elsewhere, and something follows: nothing is kept alive.
void blockHoldsReferenceAndCodeFollows(Xs & xs, bool ok)
{
    if (ok) // EXPECT: else 15
    {
        X & first = *xs.begin();
        first.ok = true;
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
    }
    else
    {
        return;
    }
    finish();
}

// An exit in the middle of the block, then a label: the block can still complete.
int blockExitsThenLabel(bool ok, bool again)
{
    if (ok) // EXPECT: else 17
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        if (again)
            goto retry;
        return 1;
    retry:
        a6();
    }
    else
    {
        return 0;
    }
    return 2;
}

// A nested `if`/`else` leaves on one branch only: the block continues on the other.
int blockNestedIfLeavesOnOneBranch(bool ok, bool again)
{
    if (ok) // EXPECT: else 16
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        if (again)
            return 1;
        else
            a6();
    }
    else
    {
        return 0;
    }
    return 2;
}

// The `try` block completes; only the handler leaves.
int blockTryCompletes(bool ok)
{
    if (ok) // EXPECT: else 19
    {
        a1();
        a2();
        a3();
        a4();
        try
        {
            a5();
        }
        catch (...)
        {
            throw;
        }
    }
    else
    {
        return 0;
    }
    return 1;
}

// The `try` block leaves, but a handler completes.
int blockHandlerCompletes(bool ok)
{
    if (ok) // EXPECT: else 19
    {
        a1();
        a2();
        a3();
        a4();
        try
        {
            return a9();
        }
        catch (...) // Ok: a fixture
        {
            note("failed");
        }
    }
    else
    {
        return 0;
    }
    return 1;
}

// The gate counts lines of the block, comments included: one statement, ten lines.
void blockIsLongByComments(bool ok)
{
    if (ok) // EXPECT: else 13
    {
        // one
        // two
        // three
        // four
        // five
        // six
        // seven
        a1();
    }
    else
        return;
}

// Few statements but a nested loop: long by lines, short by direct statement count.
void blockIsLongByNestedLoop(Xs & xs, bool ok)
{
    if (ok) // EXPECT: else 13
    {
        for (auto & x : xs)
        {
            if (!x.ok)
                continue;
            a1();
            a2();
            a3();
        }
    }
    else
        return;
}

// ---------------------------------------------------------------------------------------------
// `else`: must stay silent
// ---------------------------------------------------------------------------------------------

void guardAlreadyFirst(X * x)
{
    if (!x)
        return;
    a1();
    a2();
    a3();
    a4();
    a5();
    a6();
    a7();
    a8();
}

// The block under `if` spans 9 lines and holds 7 statements: below the line gate, above the statement gate.
void blockBetweenGates(bool ok)
{
    if (ok)
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
    }
    else
        return;
}

// 4 statements on 6 lines: below both gates.
void blockBelowBothGates(bool ok)
{
    if (ok)
    {
        a1();
        a2();
        a3();
        a4();
    }
    else
        return;
}

void elseDoesWork(bool ok)
{
    if (ok)
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        a8();
    }
    else
    {
        finish();
    }
}

// Both branches leave: nothing continues under the condition.
int bothLeave(bool ok)
{
    if (ok)
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        return a9();
    }
    else
    {
        return 0;
    }
}

// The block leaves on every path through a nested `if`/`else`.
int blockLeavesThroughNestedIf(bool ok, bool again)
{
    if (ok)
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        if (again)
        {
            a7();
            return 1;
        }
        else
        {
            throw Error("no retries left");
        }
    }
    else
    {
        return 0;
    }
}

// The block leaves on every path through `try`/`catch`.
int blockLeavesThroughTry(bool ok)
{
    if (ok)
    {
        a1();
        a2();
        a3();
        a4();
        try
        {
            a5();
            return a9();
        }
        catch (...)
        {
            a6();
            throw;
        }
    }
    else
    {
        return 0;
    }
}

// The block leaves on every path through a `switch` with a `default`.
int blockLeavesThroughSwitch(bool ok, int k)
{
    if (ok)
    {
        a1();
        a2();
        a3();
        a4();
        switch (k)
        {
            case 1:
                return 1;
            case 2:
                a5();
                return 2;
            default:
                throw Error("unknown");
        }
    }
    else
    {
        return 0;
    }
}

// The same, the `switch` covers every enumerator and has no `default`.
int blockLeavesThroughCoveredSwitch(bool ok, Kind kind)
{
    if (ok)
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        switch (kind)
        {
            case Kind::One:
                return 1;
            case Kind::Two:
                return 2;
        }
    }
    else
    {
        return 0;
    }
}

// A `break` inside the `switch` leaves the `switch` only: the block continues, the `else` leaves.
int blockSwitchBreaks(bool ok, int k)
{
    if (ok) // EXPECT: else 18
    {
        a1();
        a2();
        a3();
        a4();
        switch (k)
        {
            case 1:
                return 1;
            default:
                break;
        }
    }
    else
    {
        return 0;
    }
    return 2;
}

// No `default` and not an enumeration: when no label matches, the `switch` completes and the block continues.
int blockSwitchWithoutDefault(bool ok, int k)
{
    if (ok) // EXPECT: else 19
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        switch (k)
        {
            case 1:
                return 1;
            case 2:
                return 2;
        }
    }
    else
    {
        return 0;
    }
    return 3;
}

// The block ends with a call that never returns.
void blockEndsWithNoReturn(bool ok)
{
    if (ok)
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        fail();
    }
    else
    {
        return;
    }
}

// An `else if` chain is a dispatch, not a guard.
int elseIfChain(int k)
{
    if (k == 1)
        return 1;
    else if (k == 2)
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        a8();
    }
    else
        return 0;
    return 2;
}

int elseIsAnotherIf(int k)
{
    if (k == 1)
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        a8();
    }
    else if (k == 2)
        return 2;
    else
        return 0;
    return 1;
}

template <typename T>
void constexprIf(T x)
{
    if constexpr (sizeof(T) > 4)
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        a8();
    }
    else
    {
        return;
    }
}

void instantiateConstexprIf()
{
    constexprIf(1);
    constexprIf(1LL);
}

// A declaration in the condition, and something follows: hoisting it would widen its scope.
void conditionDeclaresAndCodeFollows()
{
    if (auto x = find())
    {
        use(x);
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        a8();
    }
    else
    {
        return;
    }
    finish();
}

void initStatementAndCodeFollows()
{
    if (auto x = find(); x.ok())
    {
        use(x);
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        a8();
    }
    else
    {
        return;
    }
    finish();
}

// An object with a destructor declared in the block, and something follows:
// un-nesting would keep the lock over `finish`.
void blockHoldsLockAndCodeFollows(bool ok)
{
    if (ok)
    {
        Lock lock;
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
    }
    else
    {
        return;
    }
    finish();
}

// A reference bound to a temporary keeps it alive to the end of the block, and something follows.
void blockExtendsTemporaryAndCodeFollows(bool ok)
{
    if (ok)
    {
        const Text & text = makeText();
        useText(text);
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
    }
    else
    {
        return;
    }
    finish();
}

// A scope guard declared through a macro is still an object in the tree, and something follows.
void blockHoldsMacroGuardAndCodeFollows(bool ok)
{
    if (ok)
    {
        SCOPE_EXIT({ finish(); });
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
    }
    else
    {
        return;
    }
    finish();
}

// A local of a type that depends on a template parameter may have a destructor, and something follows.
template <typename T>
void blockHoldsDependentLocalAndCodeFollows(bool ok)
{
    if (ok)
    {
        T local;
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
    }
    else
    {
        return;
    }
    finish();
}

void instantiateBlockHoldsDependentLocalAndCodeFollows()
{
    blockHoldsDependentLocalAndCodeFollows<int>(true);
    blockHoldsDependentLocalAndCodeFollows<Lock>(true);
}

// The block leaves on every path through a nested `if constexpr`. An instantiation keeps one branch only,
// so judged there the block would seem to continue.
template <typename T>
int blockLeavesThroughConstexprIf(T, bool ok)
{
    if (ok)
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        if constexpr (sizeof(T) > 4)
            return 1;
        else
            return 2;
    }
    else
    {
        return 0;
    }
}

int instantiateBlockLeavesThroughConstexprIf()
{
    return blockLeavesThroughConstexprIf(1, true) + blockLeavesThroughConstexprIf(1LL, true);
}

// The whole statement comes from a macro: nothing to edit at the place of use.
void ifComesFromMacro(bool ok)
{
    RUN_OR_RETURN(ok)
}

// The exit comes first and the work sits under `else`: the stock `readability-else-after-return` shape.
int exitFirstWorkUnderElse(bool bad)
{
    if (bad)
        return -1;
    else
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        return a9();
    }
}

// A template is reported where it is written.
template <typename T>
void templatedElseReturns(T ok)
{
    if (ok) // EXPECT: else 13
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        a8();
    }
    else
        return;
}

void instantiateTemplatedElseReturns()
{
    templatedElseReturns(true);
    templatedElseReturns(1);
}

// ---------------------------------------------------------------------------------------------
// `tail`: an `if` without `else` ends a function or loop body
// ---------------------------------------------------------------------------------------------

// The whole body of the function is one `if`.
void tailIsWholeFunction(X * x)
{
    if (x) // EXPECT: tail 12
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        a8();
    }
}

void tailAfterOtherStatements(X * x)
{
    a1();
    Lock lock;
    if (x) // EXPECT: tail 12
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        a8();
    }
}

void tailIsWholeLoopBody(Xs & xs)
{
    for (auto & x : xs)
    {
        if (x.ok) // EXPECT: tail 12
        {
            a1();
            a2();
            a3();
            a4();
            a5();
            a6();
            a7();
            a8();
        }
    }
}

void tailOfWhileBody(Xs & xs)
{
    while (xs.next())
    {
        a1();
        if (xs.good()) // EXPECT: tail 12
        {
            a1();
            a2();
            a3();
            a4();
            a5();
            a6();
            a7();
            a8();
        }
    }
}

void tailInLambda()
{
    auto f = [&](X * x)
    {
        if (x) // EXPECT: tail 12
        {
            a1();
            a2();
            a3();
            a4();
            a5();
            a6();
            a7();
            a8();
        }
    };
    f(nullptr);
}

struct Holder
{
    Holder(X * x);
    void method(X * x);
};

Holder::Holder(X * x)
{
    if (x) // EXPECT: tail 12
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        a8();
    }
}

void Holder::method(X * x)
{
    if (x) // EXPECT: tail 12
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        a8();
    }
}

// The return type of a generic lambda is not deduced until it is called: it is read from the lambda as written,
// not from its instantiation.
template <typename T>
void tailInGenericLambda(T value)
{
    auto f = [&](auto * x)
    {
        if (x) // EXPECT: tail 12
        {
            a1();
            a2();
            a3();
            a4();
            a5();
            a6();
            a7();
            a8();
        }
    };
    f(&value);
}

void instantiateTailInGenericLambda()
{
    tailInGenericLambda(1);
}

// A declaration in the condition is fine here: the `if` ends its scope.
void tailWithConditionDeclaration()
{
    if (auto x = find()) // EXPECT: tail 12
    {
        use(x);
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        a8();
    }
}

// ---------------------------------------------------------------------------------------------
// `tail`: must stay silent
// ---------------------------------------------------------------------------------------------

// 7 statements on 9 lines: below the line gate, above the statement gate.
void tailBetweenGates(X * x)
{
    if (x)
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
    }
}

void tailBelowBothGates(X * x)
{
    if (x)
    {
        a1();
        a2();
        a3();
        a4();
    }
}

void ifIsNotLast(X * x)
{
    if (x)
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        a8();
    }
    finish();
}

// Trailing-exit form (the example in the LLVM Coding Standards): the `trailing` check, not `tail`.
int trailingExit(X * x)
{
    if (x) // EXPECT: trailing 12
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        a8();
    }
    return 0;
}

// The `if` ends a block that is not a function or loop body.
void tailOfNestedBlock(X * x, bool more)
{
    if (more)
    {
        a1();
        if (x)
        {
            a1();
            a2();
            a3();
            a4();
            a5();
            a6();
            a7();
            a8();
        }
    }
    finish();
}

void tailWithElse(X * x)
{
    if (x)
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        a8();
    }
    else
    {
        finish();
    }
}

template <typename T>
void tailConstexprIf(T)
{
    if constexpr (sizeof(T) > 4)
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        a8();
    }
}

void instantiateTailConstexprIf()
{
    tailConstexprIf(1);
    tailConstexprIf(1LL);
}

// The `if` ends a `case` block: `return` there would skip what follows the `switch`.
void tailInSwitchSection(X * x, int k)
{
    switch (k)
    {
        default:
            break;
        case 1:
        {
            if (x)
            {
                a1();
                a2();
                a3();
                a4();
                a5();
                a6();
                a7();
                a8();
            }
        }
    }
    finish();
}

// ---------------------------------------------------------------------------------------------
// `trailing`: only a plain exit follows an `if` without `else`
// ---------------------------------------------------------------------------------------------

// The block returns its own value: after inverting, nothing is repeated.
int trailingBlockReturns(X * x)
{
    if (x) // EXPECT: trailing 12
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        return a9();
    }
    return -1;
}

Res trailingReturnsEmpty(X * x)
{
    a1();
    if (x) // EXPECT: trailing 12
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        a8();
    }
    return {};
}

void trailingBareReturn(X * x)
{
    a1();
    if (x) // EXPECT: trailing 12
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        a8();
    }
    return;
}

void trailingBreak(Xs & xs)
{
    while (xs.next())
    {
        if (xs.good()) // EXPECT: trailing 12
        {
            a1();
            a2();
            a3();
            a4();
            a5();
            a6();
            a7();
            a8();
        }
        break;
    }
}

// The exit computes something: repeating it before the block is not free.
int trailingComputedReturn(X * x)
{
    if (x)
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        a8();
    }
    return a9();
}

// More than the exit follows the `if`.
int trailingExitIsNotNext(X * x)
{
    if (x)
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        a8();
    }
    finish();
    return 0;
}

int trailingBelowGate(X * x)
{
    if (x)
    {
        a1();
        a2();
        a3();
        a4();
    }
    return 0;
}

// ---------------------------------------------------------------------------------------------
// Where the statement is written: attributes, macro arguments, preprocessor conditions
// ---------------------------------------------------------------------------------------------

// The block stands after an attribute.
void blockAfterAttribute(bool ok)
{
    if (ok) [[likely]] // EXPECT: else 15
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        a8();
    }
    else
    {
        return;
    }
}

// The `else` branch stands after an attribute.
void elseAfterAttribute(bool ok)
{
    if (ok) // EXPECT: else 15
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        a8();
    }
    else [[unlikely]]
    {
        return;
    }
}

// Written in place inside the argument of a macro call.
void elseInMacroArgument(bool ok)
{
    SCOPE_EXIT({
        if (ok) // EXPECT: else 15
        {
            a1();
            a2();
            a3();
            a4();
            a5();
            a6();
            a7();
            a8();
        }
        else
        {
            return;
        }
    });
    finish();
}

// A whole function passed to a macro.
DECLARE_TARGET_CODE(
void tailInMacroArgument(X * x)
{
    if (x) // EXPECT: tail 12
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        a8();
    }
}
)

// The block is written in place, but `if` and `else` come from the body of a macro.
void ifKeywordComesFromMacro(bool ok)
{
    WHEN_OR_RETURN(ok, {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        a8();
    })
}

// The `else` exists in one configuration only.
void elseUnderPreprocessorCondition(bool ok)
{
    if (ok)
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        a8();
    }
#if HAVE_ELSE
    else
    {
        return;
    }
#endif
}

// The block exists in one configuration only.
void blockUnderPreprocessorCondition(X * x)
{
    if (x)
#if HAVE_ELSE
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        a8();
    }
#else
        a1();
#endif
}

// ---------------------------------------------------------------------------------------------
// `else`: more ways to leave and to complete
// ---------------------------------------------------------------------------------------------

// A label after the `if` is no obstacle while nothing is declared.
void elseGoesTo(bool ok)
{
    if (ok) // EXPECT: else 15
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        a8();
    }
    else
    {
        goto done;
    }
    finish();
done:
    note("done");
}

// An exit in the `else`, then a label: the `else` can complete.
int elseExitsThenLabel(bool ok, bool again)
{
    if (ok)
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        if (again)
            goto retry;
    }
    else
    {
        return 0;
    retry:
        a1();
    }
    return 1;
}

// The `else` ends with an exit under a label.
int elseEndsWithLabeledExit(bool ok, bool again)
{
    if (ok) // EXPECT: else 18
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        if (again)
            goto out;
    }
    else
    {
        a1();
    out:
        return 0;
    }
    return 1;
}

// The label hides in a nested block: only the last statement decides whether the `else` completes,
// not an exit anywhere in the block.
int elseExitsThenNestedLabel(bool ok, bool again)
{
    if (ok)
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        a8();
    }
    else
    {
        if (again)
            goto inside;
        return 0;
        {
        inside:
            a1();
        }
    }
    return 1;
}

// A `break` inside a loop leaves the loop, not the `switch`: the block still leaves on every path.
int blockLeavesThroughSwitchWithLoop(bool ok, int k, Xs & xs)
{
    if (ok)
    {
        a1();
        a2();
        a3();
        a4();
        switch (k)
        {
            case 1:
                for (X & x : xs)
                {
                    x.ok = true;
                    break;
                }
                return 1;
            default:
                return 2;
        }
    }
    else
    {
        return 0;
    }
}

// `if consteval` is decided at compile time.
constexpr int constevalIf(int n)
{
    if consteval
    {
        n += 1;
        n += 2;
        n += 3;
        n += 4;
        n += 5;
        n += 6;
        n += 7;
        n += 8;
    }
    else
    {
        return 0;
    }
    return n;
}

// ---------------------------------------------------------------------------------------------
// `else`: what a declaration in the block keeps alive
// ---------------------------------------------------------------------------------------------

// A reference bound to a member of a temporary keeps the whole temporary alive, and something follows.
void blockExtendsTemporaryThroughMemberAndCodeFollows(bool ok)
{
    if (ok)
    {
        const Text & text = makePair().first;
        useText(text);
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
    }
    else
    {
        return;
    }
    finish();
}

// An initializer list has no destructor, but it keeps its array of objects alive, and something follows.
void blockHoldsInitializerListAndCodeFollows(bool ok)
{
    if (ok)
    {
        std::initializer_list<Text> list = {Text("a"), Text("b")};
        useText(*list.begin());
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
    }
    else
    {
        return;
    }
    finish();
}

// A reference bound to a temporary without a destructor: nothing is destroyed later than before.
void blockExtendsPlainTemporaryAndCodeFollows(bool ok)
{
    if (ok) // EXPECT: else 15
    {
        const int & n = a9();
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        note(n ? "some" : "none");
    }
    else
    {
        return;
    }
    finish();
}

// A temporary inside the initializer dies at the end of the declaration, wherever the declaration stands.
void blockUsesTemporaryInInitializerAndCodeFollows(bool ok)
{
    if (ok) // EXPECT: else 15
    {
        int n = measure(makeText());
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        note(n ? "some" : "none");
    }
    else
    {
        return;
    }
    finish();
}

// In a template the initializer of a reference may turn out to be a temporary with a destructor.
template <typename T>
void blockBindsReferenceToDependentInitializerAndCodeFollows(bool ok)
{
    if (ok)
    {
        const Text & text = make<T>();
        useText(text);
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
    }
    else
    {
        return;
    }
    finish();
}

void instantiateBlockBindsReferenceToDependentInitializerAndCodeFollows()
{
    blockBindsReferenceToDependentInitializerAndCodeFollows<Text>(true);
}

// ---------------------------------------------------------------------------------------------
// Sections of a `switch`: a declaration must not end up between two `case` labels
// ---------------------------------------------------------------------------------------------

// Nothing is declared, so the next `case` is no obstacle.
int elseInSwitchSection(int k, bool ok)
{
    switch (k)
    {
        case 1:
            a1();
            if (ok) // EXPECT: else 13
            {
                a1();
                a2();
                a3();
                a4();
                a5();
                a6();
                a7();
                a8();
            }
            else
                break;
            a2();
            break;
        case 2:
            return 2;
    }
    return 0;
}

// Un-nested, the declaration would be skipped by the jump to the next `case`.
int elseInSwitchSectionWithDeclaration(int k, bool ok)
{
    switch (k)
    {
        case 1:
            a1();
            if (ok)
            {
                int n = a9();
                a1();
                a2();
                a3();
                a4();
                a5();
                a6();
                note(n ? "some" : "none");
            }
            else
                break;
            a2();
            break;
        case 2:
            return 2;
    }
    return 0;
}

// The `if` stands right after its `case` and ends the `switch`: nothing follows it.
void elseEndsSwitchRightAfterCase(int k, bool ok)
{
    switch (k)
    {
        case 1:
            a1();
            break;
        default:
            if (ok) // EXPECT: else 13
            {
                Lock lock;
                a1();
                a2();
                a3();
                a4();
                a5();
                a6();
                a7();
            }
            else
                return;
    }
}

// The `if` stands right after its `case`, and `break` follows it.
void trailingRightAfterCase(X * x, int k)
{
    switch (k)
    {
        case 1:
            if (x) // EXPECT: trailing 12
            {
                a1();
                a2();
                a3();
                a4();
                a5();
                a6();
                a7();
                a8();
            }
            break;
        default:
            finish();
    }
}

// Un-nested, the declaration would be skipped by the jump to the next `case`.
void trailingInSwitchSectionWithDeclaration(X * x, int k)
{
    switch (k)
    {
        case 1:
            a1();
            if (x)
            {
                int n = a9();
                a1();
                a2();
                a3();
                a4();
                a5();
                a6();
                note(n ? "some" : "none");
            }
            break;
        default:
            finish();
    }
}

// The same for a declaration in the condition.
void trailingInSwitchSectionWithConditionDeclaration(int k)
{
    switch (k)
    {
        case 1:
            a1();
            if (auto x = find())
            {
                use(x);
                a1();
                a2();
                a3();
                a4();
                a5();
                a6();
                a7();
            }
            break;
        default:
            finish();
    }
}

// The same for an init statement.
void trailingInSwitchSectionWithInitStatement(int k)
{
    switch (k)
    {
        case 1:
            a1();
            if (auto x = find(); x.ok())
            {
                use(x);
                a1();
                a2();
                a3();
                a4();
                a5();
                a6();
                a7();
            }
            break;
        default:
            finish();
    }
}

// The `if` stands right after a label.
void trailingRightAfterLabel(X * x, bool again)
{
    a1();
retry:
    if (x) // EXPECT: trailing 13
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        if (again)
            goto retry;
    }
    return;
}

// The last section: no label follows the declaration.
void trailingInLastSwitchSectionWithDeclaration(X * x, int k)
{
    switch (k)
    {
        case 1:
            a1();
            break;
        default:
            a1();
            if (x) // EXPECT: trailing 12
            {
                int n = a9();
                a1();
                a2();
                a3();
                a4();
                a5();
                a6();
                note(n ? "some" : "none");
            }
            break;
    }
}

// ---------------------------------------------------------------------------------------------
// `tail` and `trailing`: return types and plain exits
// ---------------------------------------------------------------------------------------------

// `auto` deduced to `void`.
auto tailInFunctionDeducedToNothing(X * x)
{
    if (x) // EXPECT: tail 12
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        a8();
    }
}

// `auto` deduced from a `return` with a value: `return;` first would not compile.
auto tailInFunctionDeducedToValue(X * x)
{
    if (x)
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        return a9();
    }
}

bool trailingReturnsFalse(X * x)
{
    if (x) // EXPECT: trailing 12
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        return true;
    }
    return false;
}

bool trailingReturnsTrue(X * x)
{
    if (x) // EXPECT: trailing 12
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        return false;
    }
    return true;
}

X * trailingReturnsNull(X * x)
{
    if (x) // EXPECT: trailing 12
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        return x;
    }
    return nullptr;
}

void trailingContinue(Xs & xs)
{
    while (xs.next())
    {
        a1();
        if (xs.good()) // EXPECT: trailing 12
        {
            a1();
            a2();
            a3();
            a4();
            a5();
            a6();
            a7();
            a8();
        }
        continue;
    }
}

// `main` may end without `return` and still returns a value: `return;` first would not compile.
int main(int argc, char **)
{
    if (argc > 1)
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        a8();
    }
}

// ---------------------------------------------------------------------------------------------
// A block that is nothing but an exit is an early exit already, however many lines it takes
// ---------------------------------------------------------------------------------------------

void tailBlockIsOneExit(Xs & xs, int limit)
{
    for (X & x : xs)
    {
        a1();
        if (x.ok)
        {
            throw
                limit
                    + 1
                    + 2
                    + 3
                    + 4
                    + 5
                    + 6;
        }
    }
}

int trailingBlockIsOneExit(X * x)
{
    a1();
    if (x)
    {
        // one
        // two
        // three
        // four
        // five
        // six
        // seven
        return 1;
    }
    return 0;
}

// Work and then an exit is not a guard.
void tailBlockEndsWithExit(Xs & xs)
{
    for (X & x : xs)
    {
        a1();
        if (x.ok) // EXPECT: tail 12
        {
            a1();
            a2();
            a3();
            a4();
            a5();
            a6();
            a7();
            break;
        }
    }
}

// A block that ends by failing is the error path: inverted, it would become the code that falls through.
void tailBlockEndsWithThrow(X * x)
{
    if (x)
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        throw Error(makeText());
    }
}

// The same for a call of a function that does not return.
void tailBlockEndsWithNoReturnCall(Xs & xs)
{
    for (X & x : xs)
    {
        if (x.ok)
        {
            a1();
            a2();
            a3();
            a4();
            a5();
            a6();
            a7();
            fail();
        }
    }
}

int trailingBlockEndsWithNoReturnCall(X * x)
{
    a1();
    if (x)
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        failWith("text");
    }
    return 0;
}

// A block without a statement does not end by failing.
void tailBlockIsEmpty(X * x)
{
    a1();
    if (x) // EXPECT: tail 12
    {
        // one
        // two
        // three
        // four
        // five
        // six
        // seven
        // eight
    }
}

// ---------------------------------------------------------------------------------------------
// Code that follows the block in another configuration would be skipped after the inversion
// ---------------------------------------------------------------------------------------------

void tailThenCodeUnderPreprocessorCondition(X * x)
{
    a1();
    if (x)
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        a8();
    }
#if HAVE_MORE
    finish();
#endif
}

// The directive is indented.
int trailingThenCodeUnderPreprocessorCondition(X * x)
{
    a1();
    if (x)
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        a8();
    }
    #if HAVE_MORE
    finish();
    #endif
    return 0;
}

// The directive after the block only closes the condition around the `if`: no configuration has code after it.
void tailUnderPreprocessorCondition(X * x)
{
    a1();
#if HAVE_ELSE
    if (x) // EXPECT: tail 13
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        a8();
    }
#endif
}

// What follows `#else` replaces the `if`, it does not follow it.
void tailWithAlternativeUnderPreprocessorCondition(X * x)
{
    a1();
#if HAVE_ELSE
    if (x) // EXPECT: tail 15
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        a8();
    }
#else
    finish();
#endif
}

int trailingUnderPreprocessorCondition(X * x)
{
    a1();
#if HAVE_ELSE
    if (x) // EXPECT: trailing 13
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        a8();
    }
#endif
    return 0;
}

// ---------------------------------------------------------------------------------------------
// More places
// ---------------------------------------------------------------------------------------------

// A `goto` before the `if` jumps to a label after it: un-nesting the block would put a declaration in between.
int elseBeforeLaterLabelWithDeclaration(bool ok, bool again)
{
    if (again)
        goto done;
    if (ok)
    {
        int n = a9();
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        note(n ? "some" : "none");
    }
    else
        return 0;
    a2();
done:
    return 1;
}

// Falling off the end of a `do` body goes on to the condition, as `continue` does.
void tailInDoWhile(Xs & xs)
{
    do
    {
        a1();
        if (xs.good()) // EXPECT: tail 12
        {
            a1();
            a2();
            a3();
            a4();
            a5();
            a6();
            a7();
            a8();
        }
    } while (xs.next());
}

// A part of the condition exists in one configuration only.
void conditionUnderPreprocessorCondition(X * x)
{
    if (x
#if HAVE_ELSE
        && x->ok
#endif
    )
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        a8();
    }
}

// A condition that opens after the exit holds code that the early exit does not skip.
int trailingThenExitThenCodeUnderPreprocessorCondition(X * x)
{
    a1();
    if (x) // EXPECT: trailing 12
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        a8();
    }
    return 0;
#if HAVE_MORE
    finish();
#endif
}
