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

An owning pointer is `boost::intrusive_ptr`, `std::shared_ptr` or `std::unique_ptr` to `DB::IAST` or to a class derived from it, by itself, as an argument of any template at any depth, or in an array. With the option `FollowRecords` a field is also reported when its type is a class, neither a template nor an AST node, that holds such a pointer in its own fields or bases. The exact rules and their limits are in the comment at the top of `AstOwningFieldCheck.cpp`.

The tree has about two hundred such fields, so the check is not enabled in `.clang-tidy`: it is a requirement for new code. The CI job `AST ownership (changed lines)` (`ci/jobs/scripts/clang_tidy_ast_ownership.py`) runs it with `FollowRecords` on the translation units a pull request touches and reports a finding only when the change touches the lines of the declaration. A finding is silenced as any clang-tidy finding, with `// NOLINT(clickhouse-ast-owning-field)` on the first line of the declaration.

## Build and run

The module must be built against the LLVM release of the clang-tidy binary that loads it; it refuses to load into a clang-tidy of another major version of LLVM.

```bash
cmake -S utils/clang-tidy-plugin -B build_clang_tidy_plugin -G Ninja -DCMAKE_BUILD_TYPE=Release \
    -DCMAKE_CXX_COMPILER=clang++-23 -DClang_DIR=/usr/lib/llvm-23/lib/cmake/clang
ninja -C build_clang_tidy_plugin

clang-tidy-23 --load=build_clang_tidy_plugin/libclickhouse_clang_tidy_plugin.so \
    --config="{InheritParentConfig: true, Checks: '-*,clickhouse-ast-owning-field', CheckOptions: {clickhouse-ast-owning-field.FollowRecords: true}}" \
    --warnings-as-errors='-*' -p <build directory> src/Parsers/ASTNameTypePair.cpp
```

`InheritParentConfig` keeps the rest of `.clang-tidy`, so a translation unit is compiled with the options in its `ExtraArgs`, as in the full clang-tidy check. `.clang-tidy` also turns every warning into an error, which `--warnings-as-errors='-*'` undoes.

## Tests

`tests/*.cpp` are fixtures: each declaration that the check is expected to report has a marker, `// EXPECT: field <lines>` or, for a finding that needs `FollowRecords`, `// EXPECT(FollowRecords): field <lines>`, where `<lines>` is the number of lines the finding spans. The CI job runs the check on them with and without the option before it analyzes anything, and fails when the findings differ from the markers.
