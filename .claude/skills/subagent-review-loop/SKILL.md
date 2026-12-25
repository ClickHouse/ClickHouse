---
name: "subagent-review-loop"
description: "Run an iterative review with one dedicated clean-context reviewer subagent: it critiques code or a diff, a plan or design, an investigation verdict, a report or a remediation proposal, and the same reviewer is kept across rounds until it explicitly says `fully approved`. Use when the user asks to run something past a subagent or an independent reviewer, wants a review loop or a review until approved, or another skill requires this review gate. Not for a one-pass review without iteration or a review by an external CLI."
---

# Subagent Review Loop

## Workflow

1. Set the review boundary: the artifact (for code, the commit or diff), the user request and the rules that apply. For a source-backed artifact, write review contract v1 first (Review Contract).
2. Start one reviewer subagent with a clean context (Starting the Reviewer; give it this conversation only when the user asks for that: `"fork"` in Claude Code, `fork_turns: "all"` in Codex) and send it the Initial reviewer ask with that boundary. In the first round leave out the author's justification of design choices. Invoking this skill is the user's request for a subagent: if you cannot start one, stop and say so, and never answer as the reviewer yourself.
3. Read the findings yourself and classify each: accept, partially accept, reject, or defer to a follow-up (Remediation Rules).
4. Turn the accepted findings into a remediation plan, with your reason for each rejected or deferred one, and send it to the same reviewer with the Later-round prompt. When you may edit the artifact and the fixes are cheap (a text edit, a small diff), apply them first and send the revised artifact with the plan.
5. If you sent only a plan, apply it once it is approved and send the revised artifact to the same reviewer. The gate is `fully approved` on the current revision of the artifact, not on a plan. When you may not edit yet, the loop pauses at the plan's `fully approved`: report it and send the applied revision to the same reviewer once edits are allowed.
6. Repeat 3-5 until the reviewer says `fully approved` or the user stops the loop.
   - When a `fully approved` answer still lists findings you accept: after an approval of the current revision, apply their fixes and ask the same reviewer once more to check only those fixes; after a plan's approval, add them to the plan and continue with step 5. When you may not edit, send the plan of those fixes once for that check and pause as in step 5.
   - The answer to that check ends the loop unless it names a blocker or raises a finding you classify as one; the non-blocking findings it raises go to the report unapplied.
   - If the reviewer still holds a blocker after you disputed it with evidence, or three later-round answers in total are `not approved` (a reopen on a finding you classify as a blocker counts as one), stop and take it to the user with both positions.
7. Run the Fresh Final Pass when it applies, then report with the status line from After Approval.

Keep one reviewer for the whole loop: keep it open until the task ends, do not respawn it during the loop (the fresh final pass comes after it), and do not add competing reviewers unless the user wants parallel opinions. If that exact reviewer cannot be reached or continued, stop the loop and report that it lost its reviewer.

Wait for each answer before you act on it. Show user-facing updates only at milestones: the synthesis of the first review, a major plan revision, the final conclusions. Do not narrate internal rounds unless the user asks for the running dialogue.

## Starting the Reviewer

The reviewer needs a clean context, tools to read the artifact, and a handle that later rounds go to.

- Claude Code: the `Agent` tool (`Task` in older versions) with `subagent_type: "general-purpose"`, not `"fork"`, which inherits this conversation. Keep the returned agent ID and send every later round with `SendMessage` to it (load it first if your tool list defers it). Pass `run_in_background: false` unless you have independent work to do while it reviews.
- Codex: `spawn_agent` with `fork_turns: "none"` and a stable `task_name`. Send every later round with `followup_task` to that agent (`send_message` alone does not give it a turn), and wait for each answer with `wait_agent`, checking that it comes from the reviewer.
- Another agent: the same three properties; without them, stop and say so.

## Review Contract

For source-backed plans, specifications, reports, or other artifacts whose fidelity depends on external requirements, define a versioned review contract before the first review:
- the business goal and promised outcome;
- source-backed requirements and constraints;
- explicitly approved cuts, assumptions, and tradeoffs;
- a provenance reference for every material requirement.

Send the current contract version with the artifact in every round. The reviewer must check both internal quality and fidelity to the contract. Change the contract only with explicit user approval and record the approved revision. If a remediation changes or removes a source requirement, stop and get that approval before treating the change as accepted.

Do not create a contract for ordinary code review without external source requirements.

## Blind-Spot Check

Both sides of the loop see a fragment: the reviewer sees the boundary it was sent, the main agent sees through its own design. The costly failure is a confident conclusion about the part nobody looked at: `fully approved` on a reply that says "X never touches errno" when one wrapper does, or on a plan whose test hangs because of a background loop nobody read.

The reviewer's side of the check is in the Initial reviewer ask. The main agent applies the same check to its own reasoning and revisions (Remediation Rules) and resolves every `Not seen` item: sends the material to the reviewer in the next round, checks it itself and reports it as checked by the author, or carries it into the final report as unreviewed.

## Required Questions

The Needed? and Mixed versions? questions of the Initial reviewer ask turn `overbuilding` and `rollout risk` from the focus list into questions with an answer. Both have slipped past `fully approved` before: a review approved changes that were correct but not needed, and a compatibility claim leaned on a passed mixed-version test that never ran the changed code.

An element without an answer to Needed? does not block approval: the main agent drops it or records its answer. `mixed versions: by reading` stays in `Not seen` until a run of the changed path with both versions, and reaches the final report.

## Remediation Rules

The main agent owns the technical judgment: the value of the loop comes from adversarial pressure, not deference.

For each review round:
- collapse the feedback into the smallest set of real problems;
- separate material issues from optional hardening;
- keep the remediation inside the review boundary. A finding is `in scope` when the artifact introduces or worsens the problem (a pre-existing defect the artifact newly reaches counts) or cannot meet the request without the fix. Any other valid finding (an untouched pre-existing defect, a cleanup of neighbouring code, a broader redesign) is a follow-up: leave it out of this artifact, record it in the remediation plan with its reference and one line on why it is separate, and list the follow-ups in the final conclusions. An artifact that grows with every round is harder to review and to revert, and the user asked for the narrower one;
- for a code artifact, propose the remediation as a series of atomic changes, each building and passing tests on its own: first those this artifact needs, then the follow-ups as later changes you do not apply here;
- challenge weak or overstated findings plainly, but run the blind-spot check on your counter-argument first: one that rests on code or behavior you have not checked is `inferred`, so check it or send it back instead of rejecting on it;
- run the blind-spot check and the required questions on your own revision before sending it: you write most of the new `never`/`always`/`only` claims and elements, and later rounds are narrow, so a premise added there gets the least scrutiny;
- propose each fix in the artifact's own form: a code change, a design constraint, a rollout or migration rule, a test plan.

## Approval Gate

Every reviewer answer ends with a binary verdict and its `Not seen` list:
- `fully approved`
- `not approved` + remaining blockers only

Anything else ("looks reasonable", "maybe") is not approval. `fully approved` covers the reviewed boundary, not the items in `Not seen`.

`blocker` is defined narrowly in the Initial reviewer ask; hold yourself to the same definition when you classify findings.

If tradeoffs remain, list them explicitly in the remediation plan; the `fully approved` on the revision that carries them covers them.

## Fresh Final Pass

The loop's reviewer may be anchored on the artifact's history: it approves what it helped shape. When the result leaves this session or a decision rests on it (a review of someone else's work such as a PR review or an audit, an investigation verdict, a design report with a recommendation), run one more pass after `fully approved`: a new reviewer with a clean context reads the final text as it will be delivered.

- Give it the final artifact, the review contract if there is one, and the facts the user supplied in this session (their data, screenshots, dates, constraints), not the loop's history or your reasoning.
- Send it the same Initial reviewer ask; it answers in the same binary form.
- Fix what it finds and confirm the fixes with the fresh reviewer under the same stop rule (Workflow step 6, counted afresh); do not start a third one. From then on it is the reviewer of this task: later changes go to it, and the review status in reports is its verdict.

Skip it for intermediate artifacts and for code that goes on to CI and a review of its own: it costs one more review.

## Prompting

Keep later prompts narrow and decisive. Because the reviewer starts with a clean context, every prompt must include the specific artifact boundary it should review: commit, diff, files, plan text, or excerpt. Send a focused diff, plan or excerpt, not a code dump.

The prompts below carry the reviewer's rules: send them as written and add task-specific asks after them.

Initial reviewer ask:

```text
Review this artifact critically. Do it yourself: do not delegate, do not edit the artifact or the workspace, and change no external state; running existing checks and tests is fine, but start no new build unless asked and write only to a scratch directory.

- Focus on bugs, regressions, spec mismatches, runtime risks, invariants, test gaps, scope control, rollout risk, migration risk, operational risk, and overbuilding relative to the request.
- For each new construct, check how the codebase already does it and cite the precedent; if there is none, say so.
- Return findings ordered by severity with concrete references: file:line for code and files; section, item or quoted text for plans and other text. No long summaries.
- Mark each finding `in scope` (the artifact introduces or worsens the problem, a pre-existing defect it newly reaches included, or cannot meet the request without the fix) or `follow-up` (any other valid finding).
- A blocker is an unresolved in-scope issue that materially affects correctness, spec compliance, runtime safety or the promised workflow, or, when a review contract is attached, an unapproved loss of a source-backed requirement or business outcome. Follow-ups, optional hardening, style, nice-to-have tests and polishing are not blockers, and neither is a wrong detail that changes no conclusion and nothing the reader would do (an off-by-one line in a citation nobody navigates by, a count no conclusion uses, a wording that keeps the meaning). A wrong fact that a conclusion or the reader's next step rests on is a blocker, however small.

Blind-spot check: you see only part of the system. Before answering, ask yourself: what am I not seeing? Where could I be wrong? Where am I taking a fragment for the whole?
- Check what you can reach yourself (the caller, the test, the config): a question you can close yourself is not a blind spot.
- Ask the same of the artifact: a never/always/only/no-other-callers/guaranteed/safe claim in it that rests on part of the evidence is a finding.
- Mark each finding `verified` (with a reference) or `inferred` (name the unseen thing it rests on), and behind every never/always/only/no-other-callers/safe claim of your own state what you actually checked.
- `Not seen`: each item names unchecked material (file, symbol, config, runtime behavior, data) and the finding or verdict it could change, or `none`.

Required questions, every round, for a change to code, configuration, data or a plan of such changes (for any other artifact, say so in one line):
- Needed? For each element the change adds, rewrites, removes or leaves behind (e.g. an include, a field, a parameter, an expression replaced by an equivalent one, a member that only duplicates another), what breaks without it? List only the elements without an answer. For an added, rewritten or left-behind element the answer names the requirement of the request or contract that goes unmet without it; "equivalent", "consistent" or "cleaner" alone is not one. An element without one is a finding, and it does not block approval by itself. A possible consumer outside what you checked (another repo, persisted data, external callers) goes into `Not seen`, not into a drop. A removed element is answered by evidence that nothing breaks; list it only with a break you found or, in `Not seen`, what you could not check.
- Mixed versions? If the change edits code that writes, reads or computes what old and new versions share during a rollout (e.g. a persisted format, a wire protocol, a coordination-store layout, values or request order, a decision each node computes on its own), a byte-identical refactor included, say whether old reads new, new reads old and both decide the same, and what checked it: a run of the changed path with both versions, or reading. A mixed-version test that never reaches the changed path is not a run. Reading only goes into `Not seen` as `mixed versions: by reading`. If no such code is edited, say so in one line.

End with a binary verdict, `fully approved` or `not approved` with the remaining blockers only, then the `Not seen` list.
```

For source-backed artifacts, append:

```text
Also review against the attached versioned review contract. Flag scope drift, unapproved loss of a source requirement or of the business outcome, and optimizations that weaken the business goal; treat them as material issues.
```

Later-round prompt:

```text
Here is my remediation plan for your findings, with the revised artifact if attached. Critique it hard. Tell me what is still wrong. Count as a blocker only what the first ask defines as one. Run the same blind-spot check and required questions on this revision, including claims and elements I added since the last round. End with the binary verdict, then `Not seen`.
```

## After Approval

If the reviewed artifact changes later in the same task (a new commit, a fixup, the user's next iteration), send that delta to the same reviewer (the fresh one, once a fresh final pass ran) before calling it done. Every report that follows a review loop states the review status of the latest revision: `review: fully approved at <revision>; not seen: <items or none>`, `review: not approved at <revision>; blockers: <items>; not seen: <items or none>`, `review: plan approved at <version>; not applied; not seen: <items or none>`, or `review: not run for <revision>`. `Not seen` items the author checked follow the line as `checked by author: <items>`.
