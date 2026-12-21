// Fixtures for the note of the early-exit checks: `this finding spans <N> lines`.
// Markers as in cases.cpp. The number of a marker is N: the lines from the line of the `if` to the last line
// of the shape, which is the end of the `else`, the closing brace of the body, or the exit that follows.

void a1();
void a2();
void a3();
void a4();
void a5();
void a6();
void a7();
void a8();
void finish();

struct X
{
    bool ok;
};

struct Xs
{
    X * begin();
    X * end();
};

#define WRAPPED(...) __VA_ARGS__

#define FOR_EACH_ITEM(items, ...) \
    for (X & item : items) \
    { \
        __VA_ARGS__ \
    }

#define OR_RETURN(...) \
    __VA_ARGS__ \
    else \
        return;

#define LEAVE(why) return

// ---------------------------------------------------------------------------------------------
// The last line of the shape
// ---------------------------------------------------------------------------------------------

// The `else` is a block: its closing brace ends the shape.
void elseBlockEndsTheShape(bool ok)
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
        finish();
        return;
    }
}

// The `else` is one statement.
void elseStatementEndsTheShape(bool ok)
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

// The closing brace of the body ends the shape, after a blank line and a comment.
void bodyBraceEndsTheShape(X * x)
{
    a1();
    if (x) // EXPECT: tail 14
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

    // nothing else to do
}

// The exit ends the shape, after a blank line and a comment.
int exitEndsTheShape(X * x)
{
    if (x) // EXPECT: trailing 14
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

    // nothing found
    return 0;
}

// ---------------------------------------------------------------------------------------------
// Macros
// ---------------------------------------------------------------------------------------------

// The whole shape is written in the argument of a macro call: it ends where it is written,
// not where the call ends.
WRAPPED(
void shapeInMacroArgument(X * x)
{
    a1();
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

void afterShapeInMacroArgument()
{
}
)

// The `if` is written in the argument, the body of the macro closes the loop: the shape ends where the call ends.
void macroBodyClosesTheLoop(Xs & xs)
{
    FOR_EACH_ITEM(xs,
        a1();
        if (item.ok) // EXPECT: tail 12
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
    )
    finish();
}

// The `if` is written in the argument, the body of the macro adds the `else`.
void macroBodyAddsTheElse(bool ok)
{
    OR_RETURN(
        if (ok) // EXPECT: else 12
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
    )
}

// The exit is a macro call written on two lines: the shape ends on the last of them.
void macroCallOnTwoLinesIsTheExit(X * x)
{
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
    LEAVE(
        "nothing to do");
}

// ---------------------------------------------------------------------------------------------
// A block or a shape that does not end in the file of the `if`: lines across two files count nothing
// ---------------------------------------------------------------------------------------------

void blockEndsInAnotherFile(X * x)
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
        finish();
        finish();
#include "pieces/closes-block-and-function.inc"

void blockBeginsInAnotherFile(X * x)
{
    a1();
    if (x)
#include "pieces/opens-block.inc"
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
        a7();
        a8();
        finish();
        finish();
    }
}

void bodyEndsInAnotherFile(X * x)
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
#include "pieces/closes-function.inc"

void exitIsInAnotherFile(X * x)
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
#include "pieces/returns.inc"
}

void elseIsInAnotherFile(bool ok)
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
#include "pieces/else-returns.inc"
}

// The block ends in another file and the shape in this one: the lines of the block cannot be counted.
void onlyBlockEndsInAnotherFile(bool ok)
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
#include "pieces/closes-block.inc"
    else
        return;
    finish();
}

// ---------------------------------------------------------------------------------------------
// A macro call that writes the parts of the `if` in another order than they are read:
// lines counted backwards say nothing
// ---------------------------------------------------------------------------------------------

#define SWAPPED(first, second) second first

int exitIsWrittenAboveTheIf(X * x)
{
    SWAPPED(
        return 0;,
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
        })
}

void blockIsWrittenAboveTheIf(X * x)
{
    a1();
    SWAPPED(
        {
            a1();
            a2();
            a3();
            a4();
            a5();
            a6();
            a7();
            a8();
        },
        if (x))
}

void blockEndIsWrittenAboveItsBeginning(X * x)
{
    a1();
    if (x)
    SWAPPED(
        a7();
        a8();
    },
    // The block begins two lines below its end: counted backwards, it would hold billions of lines.
    {
        a1();
        a2();
        a3();
        a4();
        a5();
        a6();
    )
}

// ---------------------------------------------------------------------------------------------
// Suppression: the note is at the place of its warning and goes with it
// ---------------------------------------------------------------------------------------------

int suppressedByBareComment(X * x)
{
    if (x) // NOLINT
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

int suppressedByNameOfTheCheck(X * x)
{
    if (x) // NOLINT(clickhouse-early-exit-trailing)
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

int notSuppressedByNameOfAnotherCheck(X * x)
{
    if (x) // NOLINT(clickhouse-nesting-depth) // EXPECT: trailing 12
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

int notSuppressedAtTheEndOfTheShape(X * x)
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
    return 0; // NOLINT
}
