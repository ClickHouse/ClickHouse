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

## `clickhouse-maybe-unused-*`

Three checks of `[[maybe_unused]]` on a parameter of a function or of a lambda. The attribute turns off what reports a parameter that nothing uses (`-Wunused-parameter` of the compiler, `misc-unused-parameters`) and a parameter that is only assigned to (`-Wunused-but-set-parameter`, `clang-analyzer-deadcode.DeadStores`), and then nothing tells whether it is still needed. It is needed when one build uses the parameter and another does not: under an `#if` that holds a part of the body, in `assert` or `chassert`, in a branch of `if constexpr` of a generic lambda. The checks report the attribute that is written for another reason:

| Check | Reports the attribute when | The fix |
|---|---|---|
| `clickhouse-maybe-unused-never-used` | nothing in the function names the parameter, in any branch of `#if` | remove the name of the parameter, or the parameter |
| `clickhouse-maybe-unused-no-effect` | every build uses the parameter, or the declaration has no body, or the parameter has no name | remove the attribute |
| `clickhouse-maybe-unused-else-branch` | the parameter is used only under the `#if` that holds the whole body | `UNUSED` in the branches that do not use it |

```cpp
void write([[maybe_unused]] size_t size)           /// never-used: nothing names `size`
{
    flush();
}

void resize([[maybe_unused]] size_t size)          /// no-effect: every build uses `size`
{
    buffer.resize(size);
}

void encrypt([[maybe_unused]] const String & key)  /// else-branch: `UNUSED(key);` in the `#else` says the same
{
#if USE_SSL
    encryptImpl(key);
#else
    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Built without SSL");
#endif
}

void append([[maybe_unused]] size_t size)          /// not reported: a build with `NDEBUG` drops the argument
{
    assert(size <= capacity);
}
```

One build is enough to judge. The text of the function, which has every branch of every `#if`, tells where the name of the parameter occurs. The AST of the build tells whether an occurrence outside every `#if` is a use of the parameter. The exact rules are in the comment at the top of `MaybeUnusedChecks.cpp`.

The checks say nothing where another build can need the attribute and this build does not show it:

- A use in the arguments of a macro does not count. A macro can drop an argument: `assert` with `NDEBUG`, `chassert` in `src/Parsers/LexerStandalone.h`, the second argument of `chassert` in a release build. The checks do not know which macros have several definitions, so this holds for every macro.
- A use under an `#if` does not count, including the body of a lambda that is written there.
- A parameter that the function assigns to, in any branch of `#if`, is not reported by `no-effect` and `else-branch`: the attribute can be there for a store that nothing reads. A store through a reference or a pointer, to an object of a class, and to a parameter whose type depends on a template parameter is not such a store.
- A parameter of a generic lambda inside a template is reported only by `never-used` and, when it has no name, by `no-effect`. `misc-unused-parameters` looks at such a lambda again in every instantiation of the template, where a use can be gone, for example in a discarded branch of `if constexpr`. A function template, a lambda that is not generic and a local class are looked at once, as written, and a use in a branch of `if constexpr` counts for them.

A declaration without a body is reported because the attribute does not pass from it to the definition, which needs its own.

The checks do not judge a function whose parameter list or body a macro writes, a function with an `#include` in its body or with an `#if` that it does not close, the attribute that a macro writes, and `__attribute__((unused))`.

What the text of a branch that the build skips cannot tell is taken as follows. An occurrence of the name there is a use, whatever it names, so `never-used` does not report a parameter whose name is also the name of something else in the function. A name that a macro writes there is not seen, unless the macro is defined in the function. An argument that a macro drops, there or in the branch that the build has, is not told from a use, so `else-branch` can advise `UNUSED` for a parameter that the branch names only in an `assert`.

A finding spans the lines from the attribute to the end of the body: a change that removes the last use of a parameter does not touch the line of its declaration.

## The CI jobs

The tree has hundreds of fields and has parameters that these checks report, so they are not enabled in `.clang-tidy`. Two CI jobs run them on the translation units a pull request touches and report a finding only when the change touches its lines. `AST ownership (changed lines)` (`ci/jobs/scripts/clang_tidy_ast_ownership.py`) runs the checks of the fields, with `FollowRecords`: they are requirements for new code. `Maybe unused (changed lines)` (`ci/jobs/scripts/clang_tidy_maybe_unused.py`) runs the three `clickhouse-maybe-unused-*` checks. Each check states the lines of a finding in a note, `this finding spans <N> lines`: a declaration of a field up to the line of its name, a parameter from its attribute to the end of the body of the function. Lines deleted between two lines of a finding touch it too. A finding is silenced as any clang-tidy finding, with `// NOLINT(<name of the check>)` on its first line.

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

`tests/<name of the check>/*.cpp` are the fixtures of a check of the fields: each declaration that the check is expected to report has a marker, `// EXPECT: field <lines>` or, for a finding that needs `FollowRecords`, `// EXPECT(FollowRecords): field <lines>`, where `<lines>` is the number of lines the finding spans. `undecided` in place of `field` marks a field that the translation unit cannot judge.

`tests/maybe-unused/*.cpp` are the fixtures of the three `clickhouse-maybe-unused-*` checks, which run on them together. Their markers are `// EXPECT: never <lines>`, `// EXPECT: effect <lines>` and `// EXPECT: else <lines>`, on the line of the attribute.

Each CI job runs its checks on their fixtures, those of the fields with and without the option, before it analyzes anything, and fails when the findings differ from the markers.
