from concurrent.futures import Future

import pytest

from parsl.executors import HighThroughputExecutor
from parsl.executors.errors import BadStateException


@pytest.mark.local
def test_set_bad_state_and_fail_all_continues_past_a_done_future():
    """A future that is already done (for example, a task that completed
    concurrently with set_bad_state_and_fail_all being called) raises
    InvalidStateError from set_exception. That must not stop the remaining
    tasks in the loop from being marked failed too. Regression test for
    issue #3993.
    """
    htex = HighThroughputExecutor(encrypted=True)

    already_done = Future()
    already_done.set_result(None)

    pending_1 = Future()
    pending_2 = Future()

    htex._tasks = {
        'done': already_done,
        'pending_1': pending_1,
        'pending_2': pending_2,
    }

    htex.set_bad_state_and_fail_all(Exception("boom"))

    assert htex.bad_state_is_set
    assert pending_1.done()
    assert isinstance(pending_1.exception(), BadStateException)
    assert pending_2.done()
    assert isinstance(pending_2.exception(), BadStateException)
