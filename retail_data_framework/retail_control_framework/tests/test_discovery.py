from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch
from src.discovery import discover_tables
from src.models import raw_abfss, Settings, Batch
from src.schema.schema_registry import get_schema, TableName, LINEAGE_TYPES


def folder(name, path, directory=True):
    return SimpleNamespace(name=name, path=path, isDir=lambda: directory)


class DiscoveryTests(unittest.TestCase):
    def test_azure_path(self):
        self.assertEqual(
            raw_abfss("https://sadbxlakehouse.blob.core.windows.net/uc-metastore/retail/raw/"),
            "abfss://uc-metastore@sadbxlakehouse.dfs.core.windows.net/retail/raw/")
        self.assertEqual(raw_abfss("abfss://raw@account.dfs.core.windows.net/retail/raw"),
                         "abfss://raw@account.dfs.core.windows.net/retail/raw/")

    def test_settings(self):
        s = Settings.from_widgets("csv", "retail", "control", "bronze",
                                  "https://account.blob.core.windows.net/raw/retail/")
        self.assertEqual(s.target("customer"), "retail.bronze.customer")
        self.assertEqual(s.control("batch_lock"), "retail.control.batch_lock")
        with self.assertRaises(ValueError):
            Settings.from_widgets("json", "retail", "control", "bronze",
                                  "https://account.blob.core.windows.net/raw/retail/")

    def test_matching_id_only(self):
        db = Mock()
        db.fs.ls.side_effect = lambda path: {
            "raw/": [folder("customer/", "raw/customer/"),
                     folder("product/", "raw/product/"),
                     folder("readme.txt", "raw/readme.txt", False)],
            "raw/customer/": [folder("id=1001/", "raw/customer/id=1001/"),
                              folder("id=1002/", "raw/customer/id=1002/")],
            "raw/product/": [folder("id=1002/", "raw/product/id=1002/")]
        }[path]
        self.assertEqual(discover_tables(db, "raw/", 1001), ["customer"])
        with self.assertRaises(ValueError):
            discover_tables(db, "raw/", 9999)

    def test_multiple_matching_tables(self):
        db = Mock()
        db.fs.ls.side_effect = lambda path: {
            "raw/": [folder("product/", "raw/product/"), folder("customer/", "raw/customer/")],
            "raw/customer/": [folder("id=1001/", "raw/customer/id=1001/")],
            "raw/product/": [folder("id=1001/", "raw/product/id=1001/")]
        }[path]
        with self.assertRaisesRegex(ValueError, "not registered"):
            discover_tables(db, "raw/", 1001)
        # Simulates adding product to the registry; no additional hard-coded traversal.
        with patch("src.discovery.registered_table", side_effect=lambda n: n):
            self.assertEqual(discover_tables(db, "raw/", 1001), ["customer", "product"])

    def test_target_ddl_schema(self):
        spark = Mock()
        def field(name, dtype, nullable=True):
            return SimpleNamespace(name=name, nullable=nullable,
                                   dataType=SimpleNamespace(simpleString=lambda: dtype))
        ddl = [field("customer_id", "string", False), field("loyalty_points", "bigint")]
        ddl += [field(name, dtype, False) for name, dtype in LINEAGE_TYPES.items()]
        spark.table.return_value.schema = ddl
        spark.sql.return_value.collect.return_value = [
            SimpleNamespace(column_name=f.name, is_nullable="YES" if f.nullable else "NO")
            for f in ddl]
        result = get_schema(spark, "retail.bronze.customer", TableName.customer.value)
        self.assertEqual([(f.name, f.dtype, f.required) for f in result],
                         [("customer_id", "string", True), ("loyalty_points", "bigint", False)])
        spark.table.return_value.schema = ddl[:-1]
        with self.assertRaisesRegex(ValueError, "lineage"):
            get_schema(spark, "retail.bronze.customer", "customer")

    def test_source_paths(self):
        settings = Settings.from_widgets("CSV", "retail", "control", "bronze",
            "abfss://raw@account.dfs.core.windows.net/retail/raw/")
        for source in ("pos", "pdi", "edw"):
            batch = Batch.from_widgets("1001", "2026-12-20", source)
            self.assertEqual(settings.source_root(batch.source),
                f"abfss://raw@account.dfs.core.windows.net/retail/raw/{source}/")
        with self.assertRaises(ValueError):
            Batch.from_widgets("1001", "2026-12-20", "../pdi")
