These headers come before the sources of Z3 in the include path, include the headers of the same names of Z3, and
redefine their macros `Z3_ADD_TACTIC`, `Z3_ADD_PROBE` and `Z3_ADD_SIMPLIFIER` to nothing.

A header of Z3 that declares a tactic, a probe or a simplifier also registers it by name with an `inline` global
variable, for `install_tactics` and the tactic language of the API and of the SMT-LIB frontend. A global variable with
a constructor is a root for the linker: every translation unit that includes such a header keeps all the tactics that
it names in the binary, and with them the engines that only these tactics use - the fixed-point engines, quantifier
elimination, the solver for non-linear real arithmetic, local search, and so on.

ClickHouse uses only the plain SMT core (`z3::solver::simple`), which takes no tactic by name, so the registrations are
compiled out. A tactic stays available to the code that calls it directly.
