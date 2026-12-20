from unittest import mock

import pytest

from parsl.jobs.states import JobState, JobStatus
from parsl.providers import GridEngineProvider, TorqueProvider
from parsl.providers.slurm.slurm import sacct_translate_table, squeue_translate_table


def _provider(cls, output):
    provider = cls.__new__(cls)
    provider.resources = {"7": {"status": JobStatus(JobState.RUNNING)}}
    provider.execute_wait = mock.Mock(return_value=output)
    return provider


@pytest.mark.local
@pytest.mark.parametrize("retcode,expected", [(1, JobState.RUNNING), (153, JobState.COMPLETED)])
def test_torque_qstat_return_code(retcode, expected):
    provider = _provider(TorqueProvider, (retcode, "", "error"))
    provider._status()
    assert provider.resources["7"]["status"].state == expected


@pytest.mark.local
@pytest.mark.parametrize("code,expected", [("t", JobState.RUNNING), ("Rr", JobState.RUNNING),
                                           ("T", JobState.HELD), ("Eqw", JobState.FAILED)])
def test_grid_engine_states(code, expected):
    provider = _provider(GridEngineProvider, (0, f"7 0.5 job user {code} date\n", ""))
    provider._status()
    assert provider.resources["7"]["status"].state == expected


@pytest.mark.local
def test_slurm_state_tables_are_complete():
    assert {"COMPLETING", "CONFIGURING", "RESIZING"} <= set(sacct_translate_table)
    assert {"OOM", "BF", "DL", "PR", "S"} <= set(squeue_translate_table)


@pytest.mark.local
def test_cpus_per_task_is_at_least_one():
    from parsl.providers import SlurmProvider

    with mock.patch.object(SlurmProvider, "execute_wait", return_value=(0, "", "")):
        provider = SlurmProvider(cores_per_node=2)
    provider.script_dir = "/tmp"
    provider.execute_wait = mock.Mock(return_value=(0, "Submitted batch job 5", ""))
    with mock.patch.object(SlurmProvider, "_write_submit_script") as write:
        provider.submit("true", tasks_per_node=4)
    assert "--cpus-per-task=1" in write.call_args[0][3]["scheduler_options"]
