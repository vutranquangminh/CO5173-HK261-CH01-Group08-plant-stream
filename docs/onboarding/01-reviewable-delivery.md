# Reviewable Delivery Workflow

**Document version:** 1.1

**Last updated:** 2026-10-29

**Audience:** Every Group 8 member and reviewer

This guide is the source of truth for taking plant-stream work from an idea to a merged pull request. Read it
before creating your first branch.

## 1. The Delivery Contract

Every change must be traceable and reviewable:

1. A GitHub issue explains the problem and the acceptance criteria.
2. A branch created from `main` references that issue number.
3. The branch contains concern-sized commits with Conventional Commit messages.
4. Validation evidence matches every changed surface.
5. The pull request explains intent, implementation, risk and rollback, and is squash-merged after one approval.

## 2. Create the Issue Before the Branch

Search open and closed issues first. Reuse an issue only when its problem and acceptance criteria match the work.
Otherwise open one with an issue form (**Feature**, **Bug**, **Task**, **Documentation**).

Every issue has:

- **Title:** `[plant-stream] <Imperative description>`, for example
  `[plant-stream] Score machine health per minute (BR3)`.
- **Labels** (taxonomy in `.github/labels.yml`):

  | Category  | Rule          | Values                                                                                          |
  | --------- | ------------- | ----------------------------------------------------------------------------------------------- |
  | Ownership | exactly 1     | `plant-stream`                                                                                  |
  | Type      | exactly 1     | `type: feature`, `type: bug`, `type: maintenance`, `type: documentation`                        |
  | Priority  | exactly 1     | `priority:critical`, `priority:high`, `priority:medium`, `priority:low`                         |
  | Scope     | at least 1    | `scope: simulator`, `contracts`, `spark`, `cassandra`, `app`, `eval`, `report`, `infra`, `docs` |
  | Area      | at least 1    | `area: ingestion`, `processing`, `storage`, `application`, `evaluation`, `platform`, `ci-cd`, `contract`, `submission` |
  | BR        | when relevant | `br1` ... `br8`                                                                                 |
  | Status    | exactly 1     | `status: in-progress`, `status: ready`, `status: backlog`, `status: blocked`                    |

- **Assignee** and **milestone** (M1-M5).
- **Body** with these sections:

  ```markdown
  ### Problem
  ### Why Now
  ### Scope
  ### Exclusions
  ### Acceptance Criteria
  ### Risks / Dependencies
  ### Validation Expectations
  ```

Weak issue: `Fix Spark`. Reviewable issue: `[plant-stream] Alert on machine stops within seconds (BR2)` with the
stop rule, the target table, the 5-second acceptance criterion and the validation scenario.

## 3. Create the Branch

```bash
git status --short --branch
git fetch origin main
git checkout -b plant-stream/<username>/<work-type>/<issue>-<description> origin/main
```

Examples:

```text
plant-stream/vutranquangminh/feat/12-machine-health-score
plant-stream/banhca02/feat/16-defect-detection
plant-stream/thien-nhat/docs/28-final-report
```

Work types: `feat`, `bugfix`, `docs`, `chore`, `refactor`, `test`, `infra`. One issue, one branch, one PR.
Never base a branch on another feature branch unless the PR says it is stacked.

## 4. Commit One Concern at a Time

A commit is atomic when a reviewer can state its purpose in one sentence and revert it without undoing unrelated
behavior.

Messages follow Conventional Commits, `<type>(<scope>): <subject>`:

```text
feat(spark): add BR3 machine health job
feat(cassandra): add machine_health table
fix(simulator): keep seq_no continuous after a restart
docs(report): draft section 3 worked examples
```

Bad messages: `update`, `fix everything`, `feat: add job and UI and docs`. The `[plant-stream]` tag is for issue
and PR titles only, never for commit messages.

Before each commit:

```bash
git diff -- <paths>
git add <exact paths>
git diff --cached --check
git commit -m "<type>(<scope>): <subject>"
```

After a branch is pushed, add follow-up commits. Do not amend or force-push shared history.

## 5. Validate the Changed Surfaces

| Changed surface             | Minimum evidence                                                                 |
| --------------------------- | -------------------------------------------------------------------------------- |
| `spark/`                    | `make job JOB=<job>` on sample or simulator data; `make check TABLE=<table>`     |
| `cassandra/`                | CI `cassandra-schema`; `make up` re-applies the tables                           |
| `simulator/`, `contracts/`  | records validate against `contracts/schemas`; `seq_no` continuous per producer   |
| `app/`                      | screenshot with live data; page load under 2 s                                   |
| `eval/`                     | script output committed under `eval/results/`                                    |
| `docs/`, `report/`          | links and paths resolve                                                          |
| `.github/`, root tooling    | the workflow runs on the PR                                                      |

Record the exact command and result. If a check cannot run, say why and what risk remains. "Should pass" is not
evidence; a pending or skipped check is not a pass.

## 6. Open the Pull Request

Before opening it:

```bash
git diff --check origin/main...HEAD
git log --oneline origin/main..HEAD
```

- **Title:** `[plant-stream] <Short change description>`.
- **Body:** the PR template: summary (problem and outcome), ticket and scope with `Closes #<issue>`,
  implementation by concern, validation commands and results, risk and rollback, dependencies and merge order,
  reviewer notes.
- **Draft first:** open the PR as a draft while work continues; CI skips drafts. Mark it ready for review when
  every step is done and local checks pass.
- **Labels and metadata:** the issue's ownership, type, scope and area labels, plus `has:tests`, `has:docs` or
  `has:workflows` when they apply; assignee and milestone.

## 7. Review and Merge

- One approval is required. CODEOWNERS requests reviewers automatically.
- Verify review feedback against the code; apply valid feedback in follow-up commits and answer the rest with
  evidence.
- When CI fails, open the failed step, fix the owning layer and push a follow-up commit. Never weaken a check to
  make it green.
- PRs are squash-merged: the PR title and body become the commit on `main`, so keep them accurate.
- After the merge, delete the branch and start the next issue from a fresh `origin/main`.

## 8. Final Checklist

Before the branch:

- [ ] The issue exists with acceptance criteria, labels, assignee and milestone.
- [ ] The branch name follows `plant-stream/<username>/<work-type>/<issue>-<description>` and starts from `origin/main`.

Before each commit:

- [ ] One reviewable concern, exact paths staged, staged diff inspected.
- [ ] Conventional Commit message.

Before marking the PR ready:

- [ ] Validation mapped to every changed surface, with commands and results.
- [ ] The body covers problem, scope, implementation, evidence, risk, rollback, dependencies and reviewer notes.
- [ ] `Closes #<issue>` is present.
