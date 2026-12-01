from pathlib import Path
import tempfile
import unittest

from src.etl_framework.config_loader import TableConfig, load_configs, resolve_execution_order
from src.etl_framework.engine import MetadataETLEngine


class TestMetadataETLFramework(unittest.TestCase):
    def test_topological_dependency_order(self) -> None:
        configs = load_configs("configs/pipelines.json")
        names = [c.name for c in configs]
        self.assertEqual(names, ["dim_customers", "fact_orders"])

    def test_cyclic_dependency_raises(self) -> None:
        a = TableConfig("a", "a.csv", "id", "u", depends_on=["b"])
        b = TableConfig("b", "b.csv", "id", "u", depends_on=["a"])
        with self.assertRaises(ValueError):
            resolve_execution_order({"a": a, "b": b})

    def test_incremental_load_and_audit_log(self) -> None:
        configs = load_configs("configs/pipelines.json")
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "etl.db")
            engine = MetadataETLEngine(db_path)
            try:
                first = engine.run_all(configs)
                self.assertEqual(first["tables"], {"dim_customers": 3, "fact_orders": 3})

                second = engine.run_all(configs)
                self.assertEqual(second["tables"], {"dim_customers": 0, "fact_orders": 0})

                audit_rows = engine.conn.execute(
                    "SELECT COUNT(*) FROM etl_audit_log WHERE status = 'SUCCESS'"
                ).fetchone()[0]
                self.assertEqual(audit_rows, 4)
            finally:
                engine.close()


if __name__ == "__main__":
    unittest.main()
