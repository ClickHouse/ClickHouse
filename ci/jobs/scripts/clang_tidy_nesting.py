"""The checks of nesting on the lines a pull request changes.

The checks (`utils/clang-tidy-plugin`) look at code that hides its main path
under nesting. `clickhouse-early-exit-else`, `clickhouse-early-exit-tail` and
`clickhouse-early-exit-trailing` report an `if` with a long block that an
early exit would un-nest. `clickhouse-nesting-depth` reports a statement at
the fourth level of nesting or deeper. The tree has thousands of such
statements, so the checks cannot be a part of the full clang-tidy check: they
are for the code a change touches.

They run as the checks of the fields of AST classes do, with the code of
`clang_tidy_ast_ownership.py`, and in a job of their own: a finding of these
checks advises a rewrite, and a finding of those is a requirement for new
code, so one does not make the job of the other red.
"""

from ci.jobs.scripts.clang_tidy_ast_ownership import Check, CheckSet

NESTING = CheckSet(
    "Nesting",
    (
        Check("clickhouse-early-exit-else", "nesting", "else"),
        Check("clickhouse-early-exit-tail", "nesting", "tail"),
        Check("clickhouse-early-exit-trailing", "nesting", "trailing"),
        Check("clickhouse-nesting-depth", "nesting", "depth"),
    ),
)
