import unittest
from unittest.mock import Mock
from src.models import Batch
from src.retry import RetryConfig
from src.control_cleanup import ControlCleanup


class CleanupTests(unittest.TestCase):
    def test_delete_only_requested_source_and_id(self):
        spark, lock = Mock(), Mock()
        rows = [(1001, "pos"), (1001, "pdi"), (1001, "edw"), (1002, "pos")]

        def run_sql(sql, args):
            if sql.startswith("DELETE"):
                self.assertIn("_batch_id = :id AND _source = :source", sql)
                rows[:] = [row for row in rows
                           if row != (args["id"], args["source"])]
            return Mock()

        spark.sql.side_effect = run_sql
        batch = Batch.from_widgets("1001", "2026-12-20", "pos")
        ControlCleanup(spark, RetryConfig()).delete_bronze_batch(
            "retail.bronze.customer", batch, lock, "token")
        lock.verify.assert_called_once_with(batch, "token")
        self.assertEqual(rows, [(1001, "pdi"), (1001, "edw"), (1002, "pos")])

    def test_exists_uses_same_scope(self):
        spark = Mock()
        spark.sql.return_value.collect.return_value = [1]
        batch = Batch.from_widgets("1001", "2026-12-20", "pdi")
        self.assertTrue(ControlCleanup(spark, RetryConfig()).has_rows(
            "retail.bronze.customer", batch))
        sql = spark.sql.call_args.args[0]
        self.assertIn("_batch_id = :id AND _source = :source", sql)
        self.assertEqual(spark.sql.call_args.kwargs["args"],
                         {"id": 1001, "source": "pdi"})
