from unittest import mock

import pytest

from parsl.jobs.states import JobState, JobStatus
from parsl.providers import SlurmProvider


@pytest.mark.local
def test_terminal_status_survives_next_poll():
    with mock.patch.object(SlurmProvider, "execute_wait", return_value=(0, "", "")):
        provider = SlurmProvider()
    for job_id, state in (("1", JobState.FAILED), ("2", JobState.RUNNING)):
        provider.resources[job_id] = {"job_id": job_id, "status": JobStatus(state),
                                      "job_stdout_path": "o", "job_stderr_path": "e"}
    provider.execute_wait = mock.Mock(return_value=(0, "2 RUNNING\n", ""))

    states = [s.state for s in provider.status(["1", "2"])]

    assert states == [JobState.FAILED, JobState.RUNNING]
