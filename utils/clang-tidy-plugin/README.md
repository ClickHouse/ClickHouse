# clang-tidy checks of the ClickHouse code

A module of clang-tidy checks that are specific to the ClickHouse code. clang-tidy loads it with `--load`. It is not a part of the ClickHouse build.

## `clickhouse-ast-owning-field`

Reports a field of a class derived from `DB::IAST` that holds an owning pointer to an AST node. A node owns its children through `IAST::children` only, and a field that names one child is a plain pointer set by `IAST::set`:

```cpp
class ASTExample : public IAST
{
public:
    ASTPtr expression;                    /// reported: a second owner of the child
    std::vector<ASTPtr> arguments;        /// reported
    IAST * settings = nullptr;            /// the required form: `set(settings, child)`
};
```

An owning pointer is `boost::intrusive_ptr`, `std::shared_ptr` or `std::unique_ptr` to `DB::IAST` or to a class derived from it, by itself, as an argument of any template at any depth, or in an array. With the option `FollowRecords` a field is also reported when its type is a class, neither a template nor an AST node, that holds such a pointer in its own fields or bases. The exact rules and their limits are in the comment at the top of `AstFieldChecks.cpp`.

## `clickhouse-ast-unnamed-child-pointer`

Reports a field of a class derived from `DB::IAST` that points to an AST node and that `forEachPointerToChild` of the class does not name. When a visitor replaces a child, `IAST::updatePointerToChild` repairs the fields this method names. A field it does not name keeps the old node: a plain pointer is left dangling, and an owning pointer keeps a node that is no longer in the tree.

```cpp
class ASTExample : public IAST
{
public:
    IAST * settings = nullptr;            /// named below
    ASTExpressionList * columns = nullptr; /// named below
    IAST * comment = nullptr;             /// reported: the method does not name it

protected:
    void forEachPointerToChild(std::function<void(IAST **, boost::intrusive_ptr<IAST> *)> f) override
    {
        f(&settings, nullptr);
        f(reinterpret_cast<IAST **>(&columns), nullptr);
    }
};
```

A field points to a node when it holds an owning pointer, as above, or a plain pointer to `DB::IAST` or to a class derived from it. A field is named when the body of the method that its own class declares refers to it as a member of `this`; what the body does with the field is not looked at. A field of a class that declares no `forEachPointerToChild` is reported too. A method of a base or of a derived class does not count.

A translation unit cannot always tell, and then the check reports that, with a message of its own that ends with `cannot be told here`:

- The method is declared in the class and defined in a source file. Only a translation unit with that definition can tell which fields it names; any other reports every field that can point to a node.
- No pointer to a node is found in the type of a field, and a pointer there is to a class that is not defined in the translation unit: it is only declared (`class ASTStorage;` and `ASTStorage * storage`), or it is a specialization of a template that nothing there instantiates. Only a translation unit with the definition can tell whether it is a node. The field is reported unless a body that is seen names it.

The CI job drops such a finding when another analyzed translation unit that includes the header does not report the same about the field, and fails with it otherwise. `clickhouse-ast-owning-field` says nothing about a pointer to a class that is not defined. Neither check looks at a class that is not defined and is not behind a pointer, such as `Target` in `std::vector<Target>` after `struct Target;`.

The check cannot tell whether the node of a field is in `children`. A field that is not there on purpose, and a field of a type the method cannot take, such as `boost::intrusive_ptr` to a derived class, is silenced with `// NOLINT(clickhouse-ast-unnamed-child-pointer)` and the reason.

Not seen by the check: a child replaced by an assignment to `children[i]` without a call of `updatePointerToChild`; a field set to null while its node stays in `children`; a child replaced by a node of another class; an index into `children` that is out of date; a derived class whose method does not call the method of its base. An anonymous struct or union is one field without a name for the check: the method cannot name it, so with `FollowRecords` it is reported when its members point to a node.

## `clickhouse-early-exit-else`, `clickhouse-early-exit-tail`, `clickhouse-early-exit-trailing`

Report an `if` with a braced block of at least `LineThreshold` lines (20, braces included) that an early exit would un-nest. The three shapes:

```cpp
if (part)                                 /// clickhouse-early-exit-else: the `else` always leaves
{
    ...
}
else
    return false;

for (const auto & part : parts)
{
    if (part->isActive())                 /// clickhouse-early-exit-tail: the `if` ends the body of a loop
    {                                     /// or of a function that returns nothing
        ...
    }
}

if (storage)                              /// clickhouse-early-exit-trailing: only a plain exit follows the `if`
{
    ...
}
return false;
```

The rewrite is to invert the condition, leave first (with `return` or `continue`, or with the exit that follows) and keep the block one level up. A plain exit costs nothing to repeat before the block: `break`, `continue`, `return` without a value or with `{}`, `true`, `false`, `nullptr` or an integer in decimal digits. The checks are locators: a finding names a place where the shape is present and the rewrite is mechanical, not a verdict that the code is bad.

Not reported: a link or the head of an `else if` chain; `if constexpr` and `if consteval`; a block that is nothing but an exit, which is an early exit already; a block that ends with `throw` or with a call of a function that does not return, which is the error path; an `if` that comes from the body of a macro. The checks also stay silent where the rewrite would change the behavior or could not be done in place: for `else`, the condition declares a variable or the block declares an object with a destructor while code follows the `if`; for `else` and `trailing`, a `case` or a label later in the same block would jump over a declaration; a preprocessor directive stands between the `if` and its block or between the block and the `else`; for `tail` and `trailing`, an `#if` opens between the block and the end of the shape. The exact rules and their limits are in the comment at the top of `NestingChecks.cpp`.

## `clickhouse-nesting-depth`

Reports every `if`, loop, `switch` and `try` that is nested deeper than `Threshold` levels (3) within its function or lambda. An `else if` continues the level of its `if`. Not a level: an `if` without `else` whose block is nothing but an exit, a function-try-block, a statement that comes from the body of a macro. Each statement over the threshold is reported on its own line, so a change that adds one under statements it does not touch has the finding on a line it changes.

## The CI jobs

The tree has hundreds of fields and thousands of statements that these checks report, so they are not enabled in `.clang-tidy`. Two CI jobs run them on the translation units a pull request touches and report a finding only when the change touches its lines. `AST ownership (changed lines)` (`ci/jobs/scripts/clang_tidy_ast_ownership.py`) runs the checks of the fields, with `FollowRecords`: they are requirements for new code. `Nesting (changed lines)` (`ci/jobs/scripts/clang_tidy_nesting.py`) runs the four checks of `NestingChecks.cpp`: they point at a rewrite in the code a change touches. Each check states the lines of a finding in a note, `this finding spans <N> lines`: a declaration of a field up to the line of its name, an `if` up to the last line of its shape (the end of the `else`, the closing brace of the body, the exit that follows), a statement that is nested too deep its own line. So a change that adds, modifies or deletes a line inside a block which is reported, or which now reaches the threshold, gets the finding even when the line of the `if` is not changed. A finding in a changed fragment (`.inc`, `.ipp`, `.txx` and the like) is not shown: a job shows the findings in the sources and in the changed `.h` and `.hpp` files. A finding is silenced as any clang-tidy finding, with `// NOLINT(<name of the check>)` on its first line.

## Build and run

The module must be built against the LLVM release of the clang-tidy binary that loads it; it refuses to load into a clang-tidy of another major version of LLVM.

```bash
cmake -S utils/clang-tidy-plugin -B build_clang_tidy_plugin -G Ninja -DCMAKE_BUILD_TYPE=Release \
    -DCMAKE_CXX_COMPILER=clang++-23 -DClang_DIR=/usr/lib/llvm-23/lib/cmake/clang
ninja -C build_clang_tidy_plugin

clang-tidy-23 --load=build_clang_tidy_plugin/libclickhouse_clang_tidy_plugin.so \
    --config="{InheritParentConfig: true, Checks: '-*,clickhouse-ast-*', CheckOptions: {clickhouse-ast-owning-field.FollowRecords: true, clickhouse-ast-unnamed-child-pointer.FollowRecords: true}}" \
    --warnings-as-errors='-*' -p <build directory> src/Parsers/ASTNameTypePair.cpp
```

`InheritParentConfig` keeps the rest of `.clang-tidy`, so a translation unit is compiled with the options in its `ExtraArgs`, as in the full clang-tidy check. `.clang-tidy` also turns every warning into an error, which `--warnings-as-errors='-*'` undoes.

## Tests

`tests/<name of the check>/*.cpp` are the fixtures of a check of the fields: each declaration that the check is expected to report has a marker, `// EXPECT: field <lines>` or, for a finding that needs `FollowRecords`, `// EXPECT(FollowRecords): field <lines>`, where `<lines>` is the number of lines the finding spans. `undecided` in place of `field` marks a field that the translation unit cannot judge. `tests/nesting/*.cpp` are the fixtures of the four checks of `NestingChecks.cpp`, which run on them together: the marker is `// EXPECT: <check> <lines>` with `else`, `tail`, `trailing` or `depth` for the check. Their blocks are written for a `LineThreshold` of 10, which `tests/nesting/.clang-tidy` sets, so a case stays short enough to read. Each CI job runs its checks on their fixtures, those of the fields with and without the option, before it analyzes anything, and fails when the findings differ from the markers.
