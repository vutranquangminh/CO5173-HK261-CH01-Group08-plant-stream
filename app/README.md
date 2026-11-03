# app

Spring Boot web app, one page per user group. Skeleton and shared components by @thien-nhat (issue #22); each BR owner
adds the view of their BR.

| Page        | User group           | BRs      | Owner |
| ----------- | -------------------- | -------- | ----- |
| Production  | Production manager   | BR1, BR2 | Trịnh Hoàng Anh |
| Maintenance | Maintenance engineer | BR3, BR4 | @vutranquangminh |
| QA          | QA staff             | BR5, BR6 | @banhca02 |
| Supply      | Supply planner       | BR7, BR8 | @thien-nhat |

Suggested stack (@thien-nhat decides in #22): Spring Boot 3 on Java 17, Spring Data Cassandra, Thymeleaf views with
Chart.js charts, HTMX polling for the 2-second refresh. Add the app as a module of the root `pom.xml` (import the
Spring Boot BOM instead of using it as parent). The compose stack serves the app on port 8080.

Conventions:
- Read Cassandra only (keyspace `plant` for solution A, `plant_b` for B, switchable); never write.
- Compute `day` in `Asia/Ho_Chi_Minh`, the same time zone as Spark.
- Auto-refresh every 2 seconds; every page loads in under 2 seconds.
- One controller and one template fragment per BR view, copied from the example view, so members do not edit
  each other's files.
- Table and query per BR: `docs/reference/02-cassandra-data-model.md`.
