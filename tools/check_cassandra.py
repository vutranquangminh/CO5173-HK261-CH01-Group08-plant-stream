"""Xem nhanh dữ liệu trong Cassandra.

Usage:
  python tools/check_cassandra.py                 # đếm số dòng từng bảng
  python tools/check_cassandra.py sensor_minute   # 10 dòng mới nhất của bảng
  python tools/check_cassandra.py sensor_minute --keyspace plant_b --limit 20
"""
import argparse

from cassandra.cluster import Cluster


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("table", nargs="?")
    parser.add_argument("--host", default="localhost")
    parser.add_argument("--keyspace", default="plant")
    parser.add_argument("--limit", type=int, default=10)
    args = parser.parse_args()

    cluster = Cluster([args.host])
    session = cluster.connect(args.keyspace)
    session.default_timeout = 30
    try:
        if args.table is None:
            tables = session.execute(
                "SELECT table_name FROM system_schema.tables WHERE keyspace_name = %s", [args.keyspace]
            )
            for row in tables:
                count = session.execute(f"SELECT COUNT(*) FROM {row.table_name}").one()[0]
                print(f"{row.table_name:<20} {count}")
        else:
            # Không có ORDER BY toàn bảng trong Cassandra: dòng trả về theo từng partition.
            for row in session.execute(f"SELECT * FROM {args.table} LIMIT {args.limit}"):
                print(row._asdict())
    finally:
        cluster.shutdown()


if __name__ == "__main__":
    main()
