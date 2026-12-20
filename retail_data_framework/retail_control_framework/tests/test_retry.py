import unittest
from unittest.mock import patch
from src.retry import RetryConfig, retry

class ConcurrentAppendException(Exception):
    pass

class RetryTests(unittest.TestCase):
    @patch("src.retry.time.sleep")
    @patch("src.retry.random.uniform", return_value=0.5)
    def test_retry_on_conflict(self, jitter, sleep):
        calls = []
        def operation():
            calls.append(1)
            if len(calls) < 3:
                raise ConcurrentAppendException()
            return "ok"
        self.assertEqual(retry(operation, RetryConfig(), "test"), "ok")
        self.assertEqual([x.args[0] for x in sleep.call_args_list], [2.5, 4.5])

    @patch("src.retry.time.sleep")
    def test_no_retry_for_busy_or_schema_error(self, sleep):
        for error in (RuntimeError("ID already running"), ValueError("invalid schema")):
            with self.assertRaises(type(error)):
                retry(lambda: (_ for _ in ()).throw(error), RetryConfig(), "test")
        sleep.assert_not_called()

    @patch("src.retry.time.sleep")
    def test_max_retries(self, sleep):
        with self.assertRaises(ConcurrentAppendException):
            retry(lambda: (_ for _ in ()).throw(ConcurrentAppendException()),
                  RetryConfig(max_retries=3), "test")
        self.assertEqual(sleep.call_count, 3)
