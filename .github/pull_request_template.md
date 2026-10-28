## What changed

<!-- Which BR, job, table or page. Add the tvX / brX labels. -->

Closes #

## How it was tested

- [ ] Runs with `docker compose -f docker-compose.dev.yml up -d`
- [ ] The Spark job writes the expected Cassandra table (`python tools/check_cassandra.py <table>`)
- [ ] Shared topic schemas or tables changed: labelled `contract` and announced to the team
- [ ] No `checkpoints/`, `data/` or `.venv/` committed

## Screenshots or output

