-- plant   : giải pháp A (Structured Streaming liên tục)
-- plant_b : giải pháp B (cùng code, trigger availableNow chạy theo lịch)
-- Dev chạy một node nên dùng SimpleStrategy, RF 1.
CREATE KEYSPACE IF NOT EXISTS plant
  WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

CREATE KEYSPACE IF NOT EXISTS plant_b
  WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};
