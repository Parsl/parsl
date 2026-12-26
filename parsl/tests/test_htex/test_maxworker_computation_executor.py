import random

import pytest

import parsl
from parsl.config import Config
from parsl.executors.high_throughput.executor import HighThroughputExecutor
from parsl.providers import LocalProvider


@pytest.mark.local
def test_max_workers_per_node():

    w = random.randint(1, 8)
    h = HighThroughputExecutor(max_workers_per_node=w,
                               provider=LocalProvider(max_blocks=0, init_blocks=0, min_blocks=0)
                               )
    c = Config(executors=[h])

    with parsl.load(c):
        assert h.max_workers_per_node == w, "max_workers_per_node should be wired all the way through"
        assert h.workers_per_node == w, "max_workers_per_node is chosen in the absence of other restrictions"


@pytest.mark.local
def test_cores():

    p = LocalProvider(max_blocks=0, init_blocks=0, min_blocks=0)
    p.cores_per_node = 8

    h = HighThroughputExecutor(max_workers_per_node=16,
                               provider=p,
                               cores_per_worker=4
                               )
    c = Config(executors=[h])

    with parsl.load(c):
        assert h.cores_per_worker == 4, "cores_per_worker should be wired all the way through"
        assert h.workers_per_node == 2, "8 cores per node, 4 cores per worker => 2 workers"


@pytest.mark.local
def test_mem():

    p = LocalProvider(max_blocks=0, init_blocks=0, min_blocks=0)
    p.cores_per_node = 8
    p.mem_per_node = 16

    h = HighThroughputExecutor(max_workers_per_node=16,
                               provider=p,
                               cores_per_worker=4,
                               mem_per_worker=16
                               )
    c = Config(executors=[h])

    with parsl.load(c):
        assert h.mem_per_worker == 16, "mem_per_worker should be wired all the way through"
        assert h.workers_per_node == 1, "one worker gets all the memory"


@pytest.mark.local
def test_accelerators():

    p = LocalProvider(max_blocks=0, init_blocks=0, min_blocks=0)
    p.cores_per_node = 16
    p.mem_per_node = 16

    h = HighThroughputExecutor(max_workers_per_node=16,
                               provider=p,
                               cores_per_worker=4,
                               mem_per_worker=2,
                               available_accelerators=3
                               )
    c = Config(executors=[h])

    with parsl.load(c):
        assert h.workers_per_node == 3, "number of accelerators is worker constraining limit here"


@pytest.mark.local
@pytest.mark.parametrize(
    ("provider_attrs", "executor_kwargs", "expected_cause"),
    [
        ({"cores_per_node": 2}, {"cores_per_worker": 4}, r"cores_per_node=2.*cores_per_worker=4"),
        ({"mem_per_node": 8}, {"mem_per_worker": 16}, r"mem_per_node=8.*mem_per_worker=16"),
        ({}, {"max_workers_per_node": 0}, r"max_workers_per_node=0"),
        ({}, {"max_workers_per_node": -1}, r"max_workers_per_node=-1"),
    ],
)
def test_less_than_one_worker_per_node_raises(provider_attrs, executor_kwargs, expected_cause):
    p = LocalProvider(max_blocks=0, init_blocks=0, min_blocks=0)
    for attr, value in provider_attrs.items():
        setattr(p, attr, value)

    with pytest.raises(ValueError, match=expected_cause):
        HighThroughputExecutor(provider=p, **executor_kwargs)


@pytest.mark.local
def test_no_provider_hints_defaults_to_one_worker():
    p = LocalProvider(max_blocks=0, init_blocks=0, min_blocks=0)
    h = HighThroughputExecutor(provider=p, cores_per_worker=16, mem_per_worker=64)
    assert h.workers_per_node == 1
