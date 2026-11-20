import pathlib
import sys

import parsl

from .. import util


@parsl.python_app
def add(a, b):
    return a + b


with util.load(pathlib.Path(sys.argv[1]), heartbeat_threshold=10):
    exc = add(1, 2).exception(timeout=60)
    assert "does not work with this interchange" in str(exc), repr(exc)
    assert "parsl.v=2026.09.28" in str(exc), repr(exc)
