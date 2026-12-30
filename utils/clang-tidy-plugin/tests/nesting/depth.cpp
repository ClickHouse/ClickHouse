// Fixtures for the check clickhouse-nesting-depth. Markers as in cases.cpp; <check> is `depth`.
// A level is opened by `if`, a loop, `switch` or `try` (the list of Sonar cpp:S134); an `else if` continues its chain.
// The threshold is 3: every statement at the fourth level or deeper is reported.
// Some bodies here are one long `if`, which the check clickhouse-early-exit-tail reports as well.

#include <coroutine>

void work();
[[noreturn]] void fail();
void note(const char *);
bool test(int);

struct Items
{
    int * begin();
    int * end();
};

struct Text
{
    Text(const char *);
    ~Text();
};

struct Error
{
    explicit Error(const Text &);
};

[[noreturn]] void failWith(const Text &);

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

#define NOTE_IF(condition, text) \
    do \
    { \
        if (condition) \
            note(text); \
    } while (false)

template <typename Function>
struct Guard
{
    explicit Guard(Function) {}
    ~Guard() {}
};

// As in base/base/scope_guard.h: the argument becomes the body of a lambda.
#define SCOPE_EXIT(...) const Guard scope_exit_guard([&] { __VA_ARGS__; })

// As NOEXCEPT_SCOPE in src/Common/Exception.h: the argument is wrapped into statements of the macro.
#define NOEXCEPT_SCOPE(...) \
    do \
    { \
        try \
        { \
            __VA_ARGS__; \
        } \
        catch (...) /* Ok: a fixture */ \
        { \
            note("unexpected"); \
        } \
    } while (false)

void fourLevels(Items & items, bool a, bool b)
{
    for (int item : items)
    {
        if (a)
        {
            while (test(item))
            {
                if (b) // EXPECT: depth 1
                {
                    work();
                }
            }
        }
    }
}

void threeLevels(Items & items, bool a)
{
    for (int item : items)
    {
        if (a)
        {
            while (test(item))
            {
                work();
            }
        }
    }
}

// Braces do not matter: the levels are statements.
void fourLevelsWithoutBraces(Items & items, bool a)
{
    for (int item : items)
        if (a)
            for (int other : items)
                if (test(item + other)) // EXPECT: depth 1
                    work();
}

// Every statement from the fourth level on is reported, with its level.
void fiveLevels(bool a, bool b, bool c, bool d, bool e)
{
    if (a) // EXPECT: tail 15
    {
        if (b)
        {
            if (c)
            {
                if (d) // EXPECT: depth 1
                {
                    if (e) // EXPECT: depth 1
                        work();
                }
            }
        }
    }
}

// Two statements open the fourth level: both are reported.
void twoDeepPlaces(Items & items, bool a, bool b)
{
    for (int item : items)
    {
        if (a)
        {
            if (b)
            {
                if (test(item)) // EXPECT: depth 1
                    work();
                while (test(item)) // EXPECT: depth 1
                    work();
            }
        }
    }
}

// An `else if` continues the chain: the loop under it is at the second level, as under the first `if`.
void elseIfIsNotALevel(Items & items, int k)
{
    if (k == 1)
    {
        work();
    }
    else if (k == 2)
    {
        for (int item : items)
        {
            if (test(item))
                work();
        }
    }
    else if (k == 3)
    {
        work();
    }
}

// The same chain one level deeper: the innermost `if` is at the fourth level.
void elseIfChainNested(Items & items, int k, bool a)
{
    if (a) // EXPECT: tail 16
    {
        if (k == 1)
        {
            work();
        }
        else if (k == 2)
        {
            for (int item : items)
            {
                if (test(item)) // EXPECT: depth 1
                    work();
            }
        }
    }
}

// The `else` branch nests like the block under `if`.
void elseBranchNests(Items & items, bool a)
{
    if (a)
    {
        work();
    }
    else
    {
        for (int item : items)
        {
            if (test(item))
            {
                while (test(item + 1)) // EXPECT: depth 1
                    work();
            }
        }
    }
}

void tryAndSwitchAreLevels(Items & items, int k)
{
    for (int item : items)
    {
        try
        {
            switch (k)
            {
                case 1:
                    if (test(item)) // EXPECT: depth 1
                        work();
                    break;
                default:
                    break;
            }
        }
        catch (...) // Ok: a fixture
        {
            note("failed");
        }
    }
}

// The handler of a `try` is inside the same level as its block: it is indented the same.
// (sonar-java leaves the level of `try` before it visits the handlers.)
void handlerNests(Items & items, bool a)
{
    for (int item : items)
    {
        if (a) // EXPECT: tail 13
        {
            try
            {
                work();
            }
            catch (...) // Ok: a fixture
            {
                if (test(item)) // EXPECT: depth 1
                    note("failed");
            }
        }
    }
}

// A lambda is a function of its own: the count starts again inside it.
void lambdaStartsAgain(Items & items, bool a)
{
    for (int item : items)
    {
        if (a) // EXPECT: tail 13
        {
            auto check = [&]
            {
                for (int other : items)
                {
                    if (test(item + other))
                        work();
                }
            };
            check();
        }
    }
}

template <typename Function>
void each(Items & items, Function && function)
{
    for (int item : items)
        function(item);
}

// The same for a lambda passed straight into a call: no declaration stands between it and the statements around.
void lambdaArgumentStartsAgain(Items & items, bool a)
{
    for (int item : items)
    {
        if (a) // EXPECT: tail 12
        {
            each(items, [&](int other)
            {
                while (test(other))
                {
                    if (test(item + other))
                        work();
                }
            });
        }
    }
}

void fourLevelsInsideLambda(Items & items, bool a)
{
    auto check = [&]
    {
        for (int item : items)
        {
            if (a)
            {
                for (int other : items)
                {
                    if (test(item + other)) // EXPECT: depth 1
                        work();
                }
            }
        }
    };
    check();
}

// Statements that come from the body of a macro are neither reported nor counted.
void macroIsNotALevel(Items & items, bool a, bool b)
{
    for (int item : items)
    {
        if (a)
        {
            if (b)
            {
                NOTE_IF(test(item), "found");
            }
        }
    }
}

// A template is reported where it is written.
template <typename T>
void fourLevelsInTemplate(Items & items, T a)
{
    for (int item : items)
    {
        if (a)
        {
            while (test(item))
            {
                if (test(item + 1)) // EXPECT: depth 1
                    work();
            }
        }
    }
}

void instantiateFourLevelsInTemplate(Items & items)
{
    fourLevelsInTemplate(items, true);
    fourLevelsInTemplate(items, 1);
}

// Written in place inside the argument of a macro call: the levels count as anywhere else.
void fourLevelsInMacroArgument(Items & items, bool a, bool b)
{
    SCOPE_EXIT({
        for (int item : items)
        {
            if (a)
            {
                while (test(item))
                {
                    if (b) // EXPECT: depth 1
                        work();
                }
            }
        }
    });
    work();
}

// The statements of the macro around its argument are not levels.
void macroAroundArgumentIsNotALevel(Items & items, bool a, bool b)
{
    NOEXCEPT_SCOPE({
        for (int item : items)
        {
            if (a)
            {
                while (test(item))
                {
                    if (b) // EXPECT: depth 1
                        work();
                }
            }
        }
    });
}

// The levels are those of the template as written; the innermost statement exists only there.
template <typename T>
void deeperInTemplateThanInInstantiation(Items & items, T a)
{
    for (int item : items)
    {
        if (a) // EXPECT: tail 15
        {
            while (test(item))
            {
                if (test(item + 1)) // EXPECT: depth 1
                {
                    if constexpr (sizeof(T) > 100) // EXPECT: depth 1
                    {
                        if (test(item + 2)) // EXPECT: depth 1
                            work();
                    }
                }
            }
        }
    }
}

void instantiateDeeperInTemplateThanInInstantiation(Items & items)
{
    deeperInTemplateThanInInstantiation(items, true);
}

// A lambda inside the reported statement is a function of its own: its levels are not levels of the statement.
void lambdaInsideDeepStatement(Items & items, bool a, bool b)
{
    for (int item : items)
    {
        if (a) // EXPECT: tail 17
        {
            while (test(item))
            {
                if (b) // EXPECT: depth 1
                {
                    auto check = [&]
                    {
                        for (int other : items)
                            if (test(other))
                                work();
                    };
                    check();
                }
            }
        }
    }
}

// A guard is the early exit itself, not one more level: neither the bare one nor the one in braces is reported.
void guardIsNotALevel(Items & items, bool a, bool b)
{
    for (int item : items)
    {
        if (a) // EXPECT: tail 14
        {
            while (test(item))
            {
                if (b)
                    continue;
                if (test(item + 1))
                {
                    return;
                }
                work();
            }
        }
    }
}

// With an `else` the exit is one of two branches, not a guard.
void exitWithElseIsALevel(Items & items, bool a, bool b)
{
    for (int item : items)
    {
        if (a)
        {
            while (test(item))
            {
                if (b) // EXPECT: depth 1
                    return;
                else
                    work();
            }
        }
    }
}

// Work before the exit: the block is more than an exit.
void exitAfterWorkIsALevel(Items & items, bool a, bool b)
{
    for (int item : items)
    {
        if (a) // EXPECT: tail 12
        {
            while (test(item))
            {
                if (b) // EXPECT: depth 1
                {
                    work();
                    return;
                }
            }
        }
    }
}

// The block is a statement of its own that leaves on both branches.
void twoWayExitIsALevel(Items & items, bool a, bool b)
{
    for (int item : items)
    {
        if (a) // EXPECT: tail 14
        {
            while (test(item))
            {
                if (b) // EXPECT: depth 1
                {
                    if (test(item + 1)) // EXPECT: depth 1
                        return;
                    else
                        throw 1;
                }
            }
        }
    }
}

// Every way to leave makes a guard.
Task everyExitMakesAGuard(Items & items, bool a, int k)
{
    for (int item : items)
    {
        if (a) // EXPECT: tail 22
        {
            while (test(item))
            {
                if (k == 1)
                    break;
                if (k == 2)
                    throw 1;
                if (k == 3)
                    throw Error(Text("three"));
                if (k == 4)
                    fail();
                if (k == 5)
                    failWith(Text("five"));
                if (k == 6)
                    co_return;
                if (k == 7)
                    goto done;
                work();
            }
        }
    }
done:
    work();
}

// A loop written straight after `else` nests like one in braces; only an `if` there continues the chain.
void loopAfterElseIsALevel(Items & items, bool a, bool b)
{
    for (int item : items)
    {
        if (a)
        {
            if (b)
                work();
            else
                while (test(item)) // EXPECT: depth 1
                    work();
        }
    }
}

// An attribute before the exit does not change what a guard is.
void attributedGuardIsNotALevel(Items & items, bool a, bool b)
{
    for (int item : items)
    {
        if (a)
        {
            while (test(item))
            {
                if (b) [[unlikely]]
                    return;
                work();
            }
        }
    }
}

// An attribute before a block with work in it: not a guard.
void attributedBlockWithWorkIsALevel(Items & items, bool a, bool b)
{
    for (int item : items)
    {
        if (a) // EXPECT: tail 12
        {
            while (test(item))
            {
                if (b) [[unlikely]] // EXPECT: depth 1
                {
                    work();
                    return;
                }
            }
        }
    }
}

// An `if` written straight under `if (...)` nests like one in braces: it is not an `else if`.
void ifUnderIfIsALevel(Items & items, bool a, bool b)
{
    for (int item : items)
    {
        if (a)
            if (b)
                while (test(item)) // EXPECT: depth 1
                    work();
    }
}

// A template is judged as written, where `if constexpr (...) return;` is a guard. In the instantiation
// the discarded exit is gone and the `if` would be left as a level.
template <bool strict>
void discardedGuard(Items & items, bool a)
{
    for (int item : items)
    {
        if (a)
        {
            while (test(item))
            {
                if constexpr (strict)
                    return;
                work();
            }
        }
    }
}

void useDiscardedGuard(Items & items)
{
    discardedGuard<false>(items, true);
}

// A function-try-block is the body of its function: it adds no level.
void functionTryBlockIsNotALevel(Items & items, bool a)
try
{
    for (int item : items)
    {
        if (a)
        {
            if (test(item))
                work();
        }
    }
}
catch (...) // Ok: a fixture
{
    fail();
}

// `do` ... `while` is a loop like the others.
void doWhileIsALevel(Items & items, bool a)
{
    for (int item : items)
    {
        do
        {
            if (a)
            {
                if (test(item)) // EXPECT: depth 1
                    work();
            }
        } while (test(item));
    }
}

// A `switch` that always leaves is not an exit statement: the `if` around it holds code.
int switchThatLeavesIsNotAGuard(Items & items, bool a, int k)
{
    for (int item : items)
    {
        if (a)
        {
            while (test(item))
            {
                if (k > 0) // EXPECT: depth 1
                {
                    switch (k) // EXPECT: depth 1
                    {
                        case 1:
                            return 1;
                        default:
                            fail();
                    }
                }
                work();
            }
        }
        work();
    }
    return 0;
}

// The same for a `try` that always leaves.
int tryThatLeavesIsNotAGuard(Items & items, bool a, bool b)
{
    for (int item : items)
    {
        if (a)
        {
            while (test(item))
            {
                if (b) // EXPECT: depth 1
                {
                    try // EXPECT: depth 1
                    {
                        work();
                        return 1;
                    }
                    catch (...)
                    {
                        throw;
                    }
                }
                work();
            }
        }
        work();
    }
    return 0;
}

// What does not open a level is not reported itself, however deep it stands: a guard, a link of an `else if` chain,
// a statement from the body of a macro.
void notALevelUnderFourLevels(Items & items, bool a, bool b)
{
    for (int item : items)
    {
        if (a)
        {
            while (test(item))
            {
                if (b) // EXPECT: depth 1
                {
                    if (item == 1)
                        continue;
                    if (item == 2) // EXPECT: depth 1
                        work();
                    else if (item == 3)
                        work();
                    NOTE_IF(test(item), "found");
                }
                work();
            }
        }
        work();
    }
}
