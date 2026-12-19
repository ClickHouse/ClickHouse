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

## The CI job

The tree has hundreds of fields that these checks report, so they are not enabled in `.clang-tidy`: they are requirements for new code. The CI job `AST ownership (changed lines)` (`ci/jobs/scripts/clang_tidy_ast_ownership.py`) runs them with `FollowRecords` on the translation units a pull request touches and reports a finding only when the change touches the lines of the declaration. A finding is silenced as any clang-tidy finding, with `// NOLINT(<name of the check>)` on the first line of the declaration.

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

`tests/<name of the check>/*.cpp` are the fixtures of a check: each declaration that the check is expected to report has a marker, `// EXPECT: field <lines>` or, for a finding that needs `FollowRecords`, `// EXPECT(FollowRecords): field <lines>`, where `<lines>` is the number of lines the finding spans. `undecided` in place of `field` marks a field that the translation unit cannot judge. The CI job runs every check on its fixtures with and without the option before it analyzes anything, and fails when the findings differ from the markers.
