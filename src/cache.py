from __future__ import annotations

from collections import OrderedDict
from threading import RLock
from typing import Hashable, Optional


class LRUQueryCache:
    def __init__(self, capacity: int = 256):
        self.capacity = capacity
        self._store: "OrderedDict[Hashable, object]" = OrderedDict()
        self._lock = RLock()

    def get(self, key: Hashable) -> Optional[object]:
        with self._lock:
            if key not in self._store:
                return None
            self._store.move_to_end(key)
            return self._store[key]

    def set(self, key: Hashable, value: object) -> None:
        with self._lock:
            if key in self._store:
                self._store.move_to_end(key)
            self._store[key] = value
            if len(self._store) > self.capacity:
                self._store.popitem(last=False)

    def clear(self) -> None:
        with self._lock:
            self._store.clear()

    def __len__(self) -> int:
        with self._lock:
            return len(self._store)
