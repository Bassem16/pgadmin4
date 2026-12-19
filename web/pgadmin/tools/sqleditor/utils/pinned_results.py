##########################################################################
#
# pgAdmin 4 - PostgreSQL Tools
#
# Copyright (C) 2013 - 2026, The pgAdmin Development Team
# This software is released under the PostgreSQL Licence
#
##########################################################################

"""Bounded in-memory snapshots of completed Query Tool results."""

import json
import sys
import threading
import uuid
from dataclasses import dataclass


MIB = 1024 * 1024
MAX_PINS = 5
MAX_PIN_BYTES = 16 * MIB
MAX_USER_BYTES = 64 * MIB
MAX_WORKER_BYTES = 256 * MIB

# Allow for the result object, indexes and container overhead. Row bytes
# are charged separately. This is a retained-data budget, not an RSS cap.
_RESULT_OVERHEAD = 1024
_ROW_OVERHEAD = 2 * sys.getsizeof((None,))


class PinLimitError(Exception):
    """The result cannot be retained within the configured limits."""


class PinUnavailableError(Exception):
    """The requested result is unavailable or its capture was cancelled."""


class PinBudget:
    """Shared budget for stores in one worker."""

    def __init__(self, user_limit=MAX_USER_BYTES,
                 worker_limit=MAX_WORKER_BYTES):
        self.user_limit = user_limit
        self.worker_limit = worker_limit
        self._lock = threading.Lock()
        self._users = {}
        self._total = 0

    def reserve(self, user_id, maximum):
        with self._lock:
            user_bytes = self._users.get(user_id, 0)
            size = min(maximum, self.user_limit - user_bytes,
                       self.worker_limit - self._total)
            if size < _RESULT_OVERHEAD:
                raise PinLimitError('Pinned result memory limit reached.')
            self._users[user_id] = user_bytes + size
            self._total += size
            return size

    def release(self, user_id, size):
        if not size:
            return
        with self._lock:
            remaining = self._users[user_id] - size
            if remaining:
                self._users[user_id] = remaining
            else:
                del self._users[user_id]
            self._total -= size

    @property
    def used_bytes(self):
        with self._lock:
            return self._total


@dataclass(frozen=True)
class PinInfo:
    id: str
    execution_id: str
    row_count: int


@dataclass(frozen=True)
class _PinnedResult:
    info: PinInfo
    rows: tuple
    metadata: bytes
    size_bytes: int


class PinnedResultStore:
    """A store owned by one authenticated Query Tool connection.

    The caller must pass the authenticated user ID, original execution
    identity, the native JSON encoder and a bounded iterator over the
    *completed* result. The driver/HTTP layer owns cursor consistency
    and authentication. Close the store when its connection is released.
    """

    def __init__(self, user_id, budget, max_pins=MAX_PINS,
                 max_pin_bytes=MAX_PIN_BYTES):
        self._user_id = user_id
        self._budget = budget
        self._max_pins = max_pins
        self._max_pin_bytes = max_pin_bytes
        self._lock = threading.Lock()
        self._pins = {}
        self._pending = set()
        self._closed = False

    def pin(self, execution_id, rows, metadata, row_count,
            encoder=json.JSONEncoder):
        if type(row_count) is not int or row_count < 0:
            raise ValueError('Invalid result row count.')
        with self._lock:
            if self._closed:
                raise PinUnavailableError('Query Tool has been closed.')
            for pin in self._pins.values():
                if pin.info.execution_id == execution_id:
                    return pin.info
            if execution_id in self._pending:
                raise PinUnavailableError('Result pin is in progress.')
            if len(self._pins) + len(self._pending) >= self._max_pins:
                raise PinLimitError('Pinned result count limit reached.')
            reserved = self._budget.reserve(
                self._user_id, self._max_pin_bytes)
            self._pending.add(execution_id)

        def encode(value):
            return json.dumps(value, cls=encoder,
                              separators=(',', ':')).encode('utf-8')

        committed = 0
        try:
            encoded_metadata = encode(metadata)
            size = _RESULT_OVERHEAD + sys.getsizeof(encoded_metadata)
            # Even an empty row requires an encoded array and an index.
            if size + row_count * (_ROW_OVERHEAD + sys.getsizeof(b'[]')) \
                    > reserved:
                raise PinLimitError('Pinned result memory limit reached.')

            encoded_rows = []
            for row in rows:
                with self._lock:
                    if self._closed:
                        raise PinUnavailableError(
                            'Query Tool has been closed.')
                encoded = encode(row)
                size += sys.getsizeof(encoded) + _ROW_OVERHEAD
                if size > reserved:
                    raise PinLimitError('Pinned result memory limit reached.')
                encoded_rows.append(encoded)
                if len(encoded_rows) > row_count:
                    raise PinUnavailableError('Result changed during capture.')
            if len(encoded_rows) != row_count:
                raise PinUnavailableError('Incomplete result capture.')

            info = PinInfo(uuid.uuid4().hex, execution_id, row_count)
            pin = _PinnedResult(info, tuple(encoded_rows),
                                encoded_metadata, size)
            with self._lock:
                if self._closed:
                    raise PinUnavailableError('Query Tool has been closed.')
                self._pins[info.id] = pin
                committed = size
            return info
        finally:
            # Release unused reservation on success; on failure release it
            # all. A concurrent close may already have released committed
            # bytes, but never releases the unused reservation.
            with self._lock:
                self._pending.discard(execution_id)
            self._budget.release(self._user_id, reserved - committed)

    def _get(self, pin_id):
        if self._closed or pin_id not in self._pins:
            raise PinUnavailableError('Pinned result is unavailable.')
        return self._pins[pin_id]

    def get(self, pin_id):
        with self._lock:
            return self._get(pin_id).info

    def metadata(self, pin_id):
        with self._lock:
            return json.loads(self._get(pin_id).metadata)

    def window(self, pin_id, first, last):
        """One-based inclusive native Query Tool row window.

        Never return the stored snapshot itself to the caller. A close
        cannot undercount retained data while an ongoing read holds a
        reference to it. Only decoded window rows leave the store.
        """
        if (type(first) is not int or type(last) is not int
                or first < 1 or last < first):
            raise ValueError('Invalid result window.')
        with self._lock:
            return [json.loads(row) for row in
                    self._get(pin_id).rows[first - 1:last]]

    def remove(self, pin_id):
        with self._lock:
            pin = self._pins.pop(pin_id, None)
        if pin is not None:
            self._budget.release(self._user_id, pin.size_bytes)

    def close(self):
        with self._lock:
            self._closed = True
            size = sum(pin.size_bytes for pin in self._pins.values())
            self._pins.clear()
        self._budget.release(self._user_id, size)
