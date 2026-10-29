import os
import unittest
from unittest.mock import Mock

from tools.supply_schedule import run_once


class SupplyScheduleTest(unittest.TestCase):
    def test_both_keyspaces_sequential_batch(self):
        execute = Mock(return_value=Mock(returncode=0))
        self.assertEqual(run_once(["plant", "plant_b"], execute=execute), [])
        self.assertEqual([call.kwargs["env"]["KEYSPACE"] for call in execute.call_args_list], ["plant", "plant_b"])
        self.assertTrue(all(call.kwargs["env"]["RUN_MODE"] == "batch" for call in execute.call_args_list))

    def test_failure_does_not_suppress_other_keyspace(self):
        before = os.environ.get("KEYSPACE")
        execute = Mock(side_effect=[Mock(returncode=1), Mock(returncode=0)])
        self.assertEqual(run_once(["plant", "plant_b"], execute=execute), ["plant"])
        self.assertEqual(execute.call_count, 2)
        self.assertEqual(os.environ.get("KEYSPACE"), before)


if __name__ == "__main__":
    unittest.main()
