-- plant   : solution A (continuous Structured Streaming)
-- plant_b : solution B (same code, availableNow trigger run on a schedule)
-- Dev runs a single node, hence SimpleStrategy with RF 1.
CREATE KEYSPACE IF NOT EXISTS plant
  WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

CREATE KEYSPACE IF NOT EXISTS plant_b
  WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};
