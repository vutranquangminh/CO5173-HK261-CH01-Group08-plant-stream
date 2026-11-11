"""Reject another checkout before touching Docker or sending shutdown."""
import importlib.util
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
sys.path.insert(0,str(Path(__file__).resolve().parent))
spec=importlib.util.spec_from_file_location('portable_demo',Path(__file__).with_name('demo.py'))
demo=importlib.util.module_from_spec(spec);spec.loader.exec_module(demo)
class OwnershipTest(unittest.TestCase):
    def test_start_rejects_another_checkout_before_docker_mutation(self):
        with patch.object(demo,'get',return_value={'scope':'BR1–BR8','source':str(demo.ROOT/'another-checkout')}),patch.object(demo.subprocess,'run') as run:
            with self.assertRaisesRegex(RuntimeError,'another checkout'):demo.start()
            run.assert_not_called()
    def test_stop_rejects_a_different_run_without_sending_shutdown(self):
        with tempfile.TemporaryDirectory() as tmp:
            current=Path(tmp)/'current.json';current.write_text(json.dumps({'run_id':'mine','project':'plant-stream'}))
            with patch.object(demo,'CURRENT',current),patch.object(demo,'get',return_value={'run_id':'someone-else','project':'plant-stream'}),patch.object(demo,'post') as post:
                with self.assertRaisesRegex(RuntimeError,'another demo run'):demo.stop_owned()
                post.assert_not_called()
if __name__=='__main__':unittest.main()
