# A Header Declared Apart from the Data It Describes

TRIGGER
The diff adds or changes code on either side of a gap between a structure and the data read by it:
- a component that reports the structure of its output (the header: the number, order, names, and types of columns) at one moment and obtains the data at another moment, or from something other than what the header was derived from;
- code that reads the result of another query, plan, or pipeline than the one it belongs to, the answer of another system, or stored data, by a structure it assumes.

WHY IT MATTERS
- Readers of a column downcast it by the structure they rely on, and these casts are not checked in release builds. Data of another structure is then read by wrong offsets: the outcome is a memory-safety defect, not a wrong result.
- Nothing ties a header to the data unless some code does it. When both come from one derivation, they agree in what the header describes. When the data is derived again, even that is an assumption, and it holds in every test that derives both the same way.

THE INVARIANT
- Before its first use, data is brought to the structure that its readers rely on, or compared with it and rejected with an exception.
- This holds for every property the readers rely on, including the properties a header does not describe.

WHAT TO VERIFY
1) **The two derivations**
   - Find the structure that the readers of the data rely on, where it comes from, and when it is fixed. It is the header together with whatever the reading code assumes beyond it.
   - Find where the data comes from at run time, and what is derived again to produce it: planned, analyzed, inferred, opened, or requested another time.
2) **What can differ**
   - List what can differ between the two derivations: the settings and the context each one runs with; the way it is done (the same definition analyzed in another position, inside another wrapper, or in another mode); the state of the objects it reads; the data that a structure is inferred from; the answer of another system.
   - If anything in the list can differ, assume that the data can differ in every property the header describes: the number and order of columns, and the type of each column together with the types that wrap it.
   - The representation of the column in memory can differ even when nothing in the list does, because a header does not describe it at all: a column of the declared type can arrive as an object of another column class than the ordinary one for that type.
   - A property that the data copies from the structure, or from the same list the structure was built from, without deriving it again, cannot differ and needs no check.
3) **The entry point**
   - Find the point where the data enters the component, and check that the invariant holds there. A use that is only an optimization may be skipped instead when the two differ.
   - A conversion covers only the uses after it. An expression built by the declared structure and applied to the data before the conversion is the same defect.
   - For each property that the entry point leaves as it is, look for a reader that depends on it. Without such a reader it is not a finding.
4) **Whose finding it is**
   - The readers are the component itself and whatever relies on the header it reports. A difference that the component reports in its own header is settled there for the readers that take the property from that header. A later component that ignores that header has its own entry point to check.
5) **Siblings**
   - An existing component in the same position that converts shows what to expect. One that does not convert is not evidence of safety: check it by the same steps.
   - When the diff fixes one entry point, fan out: other components that derive their data again, and other readers of the same result, usually share the defect.

TESTS
- A test must make the two derivations differ, through whatever step 2 found. A test where they agree does not reach the conversion, so it shows nothing about it.

SEVERITY
- A query that can make data reach an unchecked cast in another type or column class than the cast assumes is a **Blocker**, whether the component uses the data itself or passes it on, and even when every test in the PR makes both derivations agree.
