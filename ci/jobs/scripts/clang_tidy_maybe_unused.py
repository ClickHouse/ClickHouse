"""The checks of `[[maybe_unused]]` on parameters, on the lines a pull request changes.

The checks (`utils/clang-tidy-plugin`) look at a parameter of a function or of
a lambda that is marked `[[maybe_unused]]`. `clickhouse-maybe-unused-never-used`
reports one that nothing in the function names.
`clickhouse-maybe-unused-no-effect` reports one that every build uses, one of
a declaration without a body and one without a name.
`clickhouse-maybe-unused-else-branch` reports one that is used only under the
`#if` that holds the whole body of the function. The tree has parameters they
report, so the checks cannot be a part of the full clang-tidy check: they are
for the code a change touches.

A finding takes the lines from the attribute to the end of the body of the
function, so a change that removes the last use of a parameter is told about
its attribute without touching the line of the parameter.

They run as the checks of the fields of AST classes do, with the code of
`clang_tidy_ast_ownership.py`, and in a job of their own: a finding of these
checks is about another kind of code, so one does not make the job of the
other red.
"""

from ci.jobs.scripts.clang_tidy_ast_ownership import Check, CheckSet

MAYBE_UNUSED = CheckSet(
    "Maybe unused",
    (
        Check("clickhouse-maybe-unused-never-used", "maybe-unused", "never"),
        Check("clickhouse-maybe-unused-no-effect", "maybe-unused", "effect"),
        Check("clickhouse-maybe-unused-else-branch", "maybe-unused", "else"),
    ),
)
