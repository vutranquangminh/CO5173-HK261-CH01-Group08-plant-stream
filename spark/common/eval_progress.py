"""Optional per-query progress recorder for PySpark 3.5 streaming jobs."""
import json
from pathlib import Path

from pyspark.sql.streaming import StreamingQueryListener


class ProgressRecorder(StreamingQueryListener):
    def __init__(self, path):
        super().__init__()
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)

    def onQueryStarted(self, event):
        pass

    def onQueryProgress(self, event):
        # Append each observed micro-batch; no Spark action or Cassandra query in callback.
        progress = event.progress
        data = json.loads(progress.json)
        with self.path.open("a", encoding="utf-8") as output:
            output.write(json.dumps(data) + "\n")

    def onQueryTerminated(self, event):
        pass

    def onQueryIdle(self, event):
        pass