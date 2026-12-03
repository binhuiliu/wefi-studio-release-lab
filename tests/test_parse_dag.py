from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lab"))
from parse_dag import read_graphs


class ParseDagTests(unittest.TestCase):
    def test_fineract_graph_matches_the_airflow_task_order(self):
        graphs = read_graphs(ROOT / "airflow/dags/native_fineract_batch_v1.py")
        graph = graphs["native.fineract_batch"]
        stages = ("bdt_inc1", "dfbm_fbs_biz_date", "la_ecob", "la_unpa", "acc_rbal", "jrnl_agg")
        chain = ["get_business_date", "read_release_input"] + [
            f"{stage}.{step}" for stage in stages for step in ("trigger", "wait")
        ]
        self.assertEqual({task["id"] for task in graph["tasks"]}, set(chain))
        expected_edges = set(zip(chain, chain[1:]))
        # Each trigger takes the business date from the TaskFlow XCom output.
        expected_edges.update(("get_business_date", f"{stage}.trigger") for stage in stages)
        self.assertEqual({(edge["from"], edge["to"]) for edge in graph["edges"]}, expected_edges)
        self.assertEqual({task["group"] for task in graph["tasks"]}, {None, *stages})

    def test_invalid_source_does_not_return_partial_graph(self):
        with TemporaryDirectory() as directory:
            file = Path(directory) / "bad.py"
            file.write_text("raise RuntimeError('fixture failure')\n")
            with self.assertRaisesRegex(ValueError, "bad.py"):
                read_graphs(file)
