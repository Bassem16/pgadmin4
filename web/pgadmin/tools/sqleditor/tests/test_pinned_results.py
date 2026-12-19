##########################################################################
#
# pgAdmin 4 - PostgreSQL Tools
#
# Copyright (C) 2013 - 2026, The pgAdmin Development Team
# This software is released under the PostgreSQL Licence
#
##########################################################################

import json
import threading
import unittest

from pgadmin.tools.sqleditor.utils.pinned_results import (
    PinBudget, PinnedResultStore, PinLimitError, PinUnavailableError,
)


class TestPinnedResults(unittest.TestCase):

    def setUp(self):
        self.budget = PinBudget(user_limit=32768, worker_limit=65536)
        self.store = PinnedResultStore(
            1, self.budget, max_pins=5, max_pin_bytes=8192)
        self.addCleanup(self.store.close)

    def pin(self, key, rows, metadata=None):
        return self.store.pin(key, iter(rows), metadata or {}, len(rows))

    def test_independent_results_and_windows(self):
        first = self.pin('a', [[1, None], [1, ''], [2, 'é']],
                         {'columns': ['id', 'text']})
        second = self.pin('b', [[9]], {'columns': ['value']})
        self.assertEqual(self.store.window(first.id, 2, 3),
                         [[1, ''], [2, 'é']])
        self.assertEqual(first.row_count, 3)
        self.assertEqual(self.store.window(second.id, 1, 200), [[9]])
        self.assertEqual(self.store.window(first.id, 4, 5), [])
        self.assertEqual(self.store.metadata(first.id),
                         {'columns': ['id', 'text']})

    def test_snapshot_is_immutable(self):
        rows = [[1, {'name': 'before'}]]
        metadata = {'columns': ['id', 'value']}
        pin = self.pin('a', rows, metadata)
        rows[0][1]['name'] = 'after'
        metadata['columns'].clear()
        result = self.store.window(pin.id, 1, 1)
        result[0][1]['name'] = 'modified'
        self.assertEqual(self.store.window(pin.id, 1, 1),
                         [[1, {'name': 'before'}]])
        self.assertEqual(self.store.metadata(pin.id)['columns'],
                         ['id', 'value'])

    def test_empty_result_retains_schema(self):
        pin = self.pin('a', [], {'columns': ['id']})
        self.assertEqual(pin.row_count, 0)
        self.assertEqual(self.store.window(pin.id, 1, 1), [])
        self.assertEqual(self.store.metadata(pin.id)['columns'], ['id'])

    def test_duplicate_pin_is_idempotent(self):
        first = self.pin('a', [[1]])
        used = self.budget.used_bytes
        self.assertIs(first, self.pin('a', [[2]]))
        self.assertEqual(used, self.budget.used_bytes)

    def test_count_limit_and_reuse(self):
        pins = [self.pin(str(i), [[i]]) for i in range(5)]
        with self.assertRaises(PinLimitError):
            self.pin('extra', [[6]])
        self.assertEqual(self.store.window(pins[0].id, 1, 1), [[0]])
        self.store.remove(pins[0].id)
        self.pin('extra', [[6]])

    def test_byte_limit_has_no_partial_result(self):
        old = self.pin('a', [[1]])
        used = self.budget.used_bytes
        with self.assertRaises(PinLimitError):
            self.pin('b', [['x' * 10000]])
        self.assertEqual(self.budget.used_bytes, used)
        self.assertIs(self.store.get(old.id), old)
        self.pin('b', [[2]])

    def test_incomplete_capture_releases_reservation(self):
        with self.assertRaises(PinUnavailableError):
            self.store.pin('a', iter([[1]]), {}, 2)
        self.assertEqual(self.budget.used_bytes, 0)
        with self.assertRaises(PinUnavailableError):
            self.store.pin('b', iter([[1], [2]]), {}, 1)
        self.assertEqual(self.budget.used_bytes, 0)

    def test_serialization_failure_releases_reservation(self):
        with self.assertRaises(TypeError):
            self.pin('a', [[object()]])
        self.assertEqual(self.budget.used_bytes, 0)
        self.pin('a', [[1]])

    def test_native_encoder_can_be_injected(self):
        class Encoder(json.JSONEncoder):
            def default(self, value):
                return 'native-value'

        pin = self.store.pin('a', iter([[object()]]), {}, 1, Encoder)
        self.assertEqual(self.store.window(pin.id, 1, 1), [['native-value']])

    def test_close_releases_memory(self):
        first = self.pin('a', [[1]])
        self.store.remove(first.id)
        self.store.remove(first.id)
        self.assertEqual(self.budget.used_bytes, 0)
        second = self.pin('b', [[2]])
        self.store.close()
        self.store.close()
        self.assertEqual(self.budget.used_bytes, 0)
        with self.assertRaises(PinUnavailableError):
            self.store.get(second.id)
        with self.assertRaises(PinUnavailableError):
            self.pin('c', [[3]])

    def test_other_query_tool_cannot_get_pin(self):
        other = PinnedResultStore(1, self.budget)
        self.addCleanup(other.close)
        pin = self.pin('a', [[1]])
        with self.assertRaises(PinUnavailableError):
            other.get(pin.id)
        with self.assertRaises(PinUnavailableError):
            other.window(pin.id, 1, 1)

    def test_invalid_window(self):
        pin = self.pin('a', [[1]])
        for first, last in [(0, 1), (2, 1), (1.5, 2), (True, 1)]:
            with self.assertRaises(ValueError):
                self.store.window(pin.id, first, last)

    def test_per_user_limit_shared_across_query_tools(self):
        budget = PinBudget(user_limit=4096, worker_limit=16384)
        one = PinnedResultStore(1, budget, max_pin_bytes=4096)
        other = PinnedResultStore(1, budget, max_pin_bytes=4096)
        unrelated = PinnedResultStore(2, budget, max_pin_bytes=4096)
        self.addCleanup(one.close)
        self.addCleanup(other.close)
        self.addCleanup(unrelated.close)
        pin = one.pin('a', iter([['x' * 2100]]), {}, 1)
        with self.assertRaises(PinLimitError):
            other.pin('b', iter([['x' * 1000]]), {}, 1)
        unrelated.pin('c', iter([['x' * 1000]]), {}, 1)
        one.remove(pin.id)
        other.pin('b', iter([['x' * 1000]]), {}, 1)

    def test_close_repeatedly_reclaims_budget(self):
        for i in range(50):
            pin = self.pin(str(i), [[1, 'text']])
            self.store.remove(pin.id)
            self.assertEqual(self.budget.used_bytes, 0)

    def test_large_row_count_refused_before_iteration(self):
        def rows():
            self.fail('Iterator should not be read.')
            yield None
        with self.assertRaises(PinLimitError):
            self.store.pin('a', rows(), {}, 100000)

    def test_shared_budget_includes_inflight_capture(self):
        budget = PinBudget(user_limit=8192, worker_limit=8192)
        one = PinnedResultStore(1, budget, max_pin_bytes=8192)
        other = PinnedResultStore(2, budget, max_pin_bytes=8192)
        self.addCleanup(one.close)
        self.addCleanup(other.close)
        entered = threading.Event()
        resume = threading.Event()
        errors = []

        def rows():
            entered.set()
            if not resume.wait(2):
                raise RuntimeError('Test timed out.')
            yield [1]

        def capture():
            try:
                one.pin('a', rows(), {}, 1)
            except Exception as exc:
                errors.append(exc)

        thread = threading.Thread(target=capture)
        thread.start()
        try:
            self.assertTrue(entered.wait(2))
            with self.assertRaises(PinLimitError):
                other.pin('b', iter([[2]]), {}, 1)
            with self.assertRaises(PinUnavailableError):
                one.pin('a', iter([[1]]), {}, 1)
            one.close()
        finally:
            resume.set()
            thread.join(3)
        self.assertFalse(thread.is_alive())
        self.assertEqual(len(errors), 1)
        self.assertIsInstance(errors[0], PinUnavailableError)
        self.assertEqual(budget.used_bytes, 0)
        other.pin('b', iter([[2]]), {}, 1)


if __name__ == '__main__':
    unittest.main()
