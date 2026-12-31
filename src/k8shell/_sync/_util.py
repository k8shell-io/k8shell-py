from __future__ import annotations

import time
from collections.abc import Callable
from typing import TypeVar

T = TypeVar("T")


def sleep(seconds: float) -> None:
    time.sleep(seconds)


def cleanup(func: Callable[[], object]) -> None:
    func()


def do_or_undo(func: Callable[[], T], undo: Callable[[T], object]) -> T:
    return func()
