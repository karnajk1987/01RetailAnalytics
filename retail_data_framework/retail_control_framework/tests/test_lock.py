"""Mock the lock state transitions; actual Delta transaction races need DBR."""
import importlib
import sys
import unittest
from types import ModuleType, SimpleNamespace
from unittest.mock import Mock, patch
from src.models import Batch
from src.retry import RetryConfig


def load_lock_module():
    delta = ModuleType("delta")
    delta_tables = ModuleType("delta.tables")
    delta_tables.DeltaTable = Mock()
    spark = ModuleType("pyspark")
    sql = ModuleType("pyspark.sql")
    sql.functions = Mock()
    with patch.dict(sys.modules, {
        "delta": delta, "delta.tables": delta_tables,
        "pyspark": spark, "pyspark.sql": sql
    }):
        return importlib.import_module("src.batch_lock")


class ClaimTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.module = load_lock_module()

    def setUp(self):
        self.batch = Batch.from_widgets("1001", "2026-12-20", "pos")
        self.lock = self.module.BatchLock(Mock(), "retail.control.batch_lock", RetryConfig())
        self.guard = SimpleNamespace(owner=None, generation=0)
        self.lock._get = Mock(return_value=self.guard)

    def test_new_claim_uses_guard_merge(self):
        self.lock._find = Mock(side_effect=[None, None])
        def perform_claim(batch, owner):
            self.lock._get.return_value = SimpleNamespace(owner=owner, run_id=batch.run_id)
        self.lock._claim_new = Mock(side_effect=perform_claim)
        owner = self.lock.claim(self.batch)
        self.lock._claim_new.assert_called_once_with(self.batch, owner)

    def test_competing_new_id_rejected_even_if_released(self):
        self.lock._find = Mock(side_effect=[None, SimpleNamespace(owner=None, generation=1)])
        self.lock._claim_new = Mock()
        with self.assertRaises(self.module.BatchBusyError):
            self.lock.claim(self.batch)
        self.lock._claim_new.assert_not_called()

    def test_busy_existing_id_rejected(self):
        self.lock._find = Mock(return_value=SimpleNamespace(owner="job-a", generation=2))
        with self.assertRaises(self.module.BatchBusyError):
            self.lock.claim(self.batch)

    def test_changed_generation_rejected(self):
        self.lock._find = Mock(side_effect=[
            SimpleNamespace(owner=None, generation=1),
            SimpleNamespace(owner=None, generation=2)])
        with self.assertRaises(self.module.BatchBusyError):
            self.lock.claim(self.batch)

    def test_guard_merge_same_transaction(self):
        self.lock._claim_new(self.batch, "job-token")
        sql = self.lock.spark.sql.call_args.args[0]
        self.assertIn("WHEN MATCHED AND s.id = 0", sql)
        self.assertIn("t.source = s.source", sql)
        self.assertEqual(self.lock.spark.sql.call_args.kwargs["args"]["source"], "pos")
        self.assertIn("WHEN NOT MATCHED AND s.id <> 0", sql)
        self.assertIn("generation = t.generation + 1", sql)
        self.lock.spark.sql.assert_called_once()

    def test_different_source_lookups(self):
        self.lock._find = Mock(return_value=SimpleNamespace(owner="pdi-token", generation=1))
        pdi = Batch.from_widgets("1001", "2026-12-20", "pdi")
        with self.assertRaises(self.module.BatchBusyError):
            self.lock.claim(pdi)
        self.lock._find.assert_called_once_with(1001, "pdi")
        self.lock._get.assert_called_once_with(0, "__guard__")
