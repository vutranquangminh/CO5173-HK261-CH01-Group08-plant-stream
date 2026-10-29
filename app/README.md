# app

Streamlit app, one page per user group. Skeleton by TV4 (issue #22); each member fills their own page.

| Page | User group | BRs | Owner |
|---|---|---|---|
| Production | Production manager | BR1, BR2 | TV1 |
| Maintenance | Maintenance engineer | BR3, BR4 | TV2 |
| QA | QA staff | BR5, BR6 | TV3 |
| Supply | Supply planner | BR7, BR8 | TV4 |

Conventions:
- Read Cassandra only (keyspace `plant` for solution A, `plant_b` for B); never write.
- Compute `day` in `Asia/Ho_Chi_Minh`, the same time zone as Spark.
- Auto-refresh every 2 seconds; every page loads in under 2 seconds.

## Spring Boot API (issue #22)

The read-only backend is in [`backend/`](backend/README.md). It exposes the eleven routes for BR1–BR8,
supports the `plant`/`plant_b` sources and an explicit `mock` profile, and has isolated Cassandra integration
tests. Its API contract is in [`docs/api-contract.md`](../docs/api-contract.md). The Angular UI is a separate
task; backend fixture tests do not establish that the team's Spark jobs or dashboards are complete.
