# Personal branch integration coverage

Version: 1.0 · Updated: 2026-11-09 · Audience: reviewers of the consolidated integration PR.

The delivery branch is `plant-stream/nhatthien/dev/27-integrate-eight-brs`. It incorporates upstream `main` and the Java supply/web hotfixes. Earlier feature tips are not all Git ancestors because their latest Python/UI fixes were ported or reapplied during the Java/SSE migration. Separate PRs for those original tips should not be merged again simply to reproduce their commit hashes.

| Original branch / latest change | Coverage in the integrated implementation |
| --- | --- |
| `dev/22-app-skeleton`, `0fe8a03` | The remaining tip is an empty CI merge-safety context commit, not missing application code. |
| `dev/23-dashboard-ui`, `90d9a2e` | `Dashboard.allEmpty` accounts for overview-only, repair-only and trace-only data; the corresponding Angular tests are retained. |
| `dev/24-erp-plan-generators`, `d3299c4` | Java `SupplyFixture` uses the next midnight for complete-day boundaries. The auxiliary Python live-demo producer was removed; the launcher runs the Java simulator. |
| `dev/25-material-shortage`, `b7b01c7` | Java `SupplyMath` and `SupplyJournal` cover plan validity, counter correction/reset/boundary attribution, retry identity and compaction/future-plan retention. Journal rollback/retry tests and the Python parity golden cases are retained. |
| `dev/26-material-forecast`, `f3393d9` | Java forecast calculation handles complete-day history and revised knowledge; `SupplyRegression` exercises correction, retry, known-to-null and null-to-known sink transitions. |

The Java implementation is checked against `spark/src/test/resources/supply-python-parity.json`; it does not reintroduce obsolete Python Spark jobs in order to mark the old branches as merged.

Personal `ci/fullstack` and `ci/load-test` branches include private test-PR guards, draft policies and Python-era workflows. They remain separate. The public CI/build and reusable HTTP/Spark regression tools are part of the delivered source. No older feature/test branch is deleted or automatically closed by this delivery.
