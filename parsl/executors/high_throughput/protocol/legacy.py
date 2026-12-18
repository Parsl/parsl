import logging
import pickle
from typing import Any, Dict, TypeVar, cast

import msgspec

from parsl.executors.high_throughput.protocol import messages as M
from parsl.executors.high_throughput.protocol.errors import ProtocolError
from parsl.version import VERSION

OLDEST_SUPPORTED_PARSL = "2026.10.05"

HEARTBEAT_CODE = (2 ** 32) - 1
SHUTDOWN_CODE = (2 ** 32) - 2

T = TypeVar("T")

logger = logging.getLogger(__name__)


def compatible_with(other_parsl: str) -> bool:
    if other_parsl.endswith("-dev"):
        logger.warning(
            f"Other Parsl is running a source install ({other_parsl}), so no guarantees"
            f" can be made about legacy protocol compatibility with this Parsl ({VERSION})."
            " This Parsl will assume they work together; proceed at your own risk."
        )
        return True
    return other_parsl >= OLDEST_SUPPORTED_PARSL


def encode(message: M.Message) -> bytes:
    legacy_form: Any

    match message:
        case M.ConnectionProbeReply():
            return b""  # not pickled; was sent as this byte literal pre-protocol
        case M.Tasks(tasks=tasks):
            legacy_form = tasks
        case M.Result(task_id=task_id, result=result, exception=exception):
            d: Dict[str, Any] = {"type": "result", "task_id": task_id}
            if result is not None:
                d["result"] = result
            if exception is not None:
                d["exception"] = exception
            legacy_form = d
        case M.Registration():
            legacy_form = {
                "type": "registration",
                "parsl_v": message.parsl_v,
                "python_v": message.python_v,
                "packages": message.packages,
                "worker_count": message.worker_count,
                "uid": message.uid,
                "block_id": message.block_id,
                "start_time": message.start_time,
                "drain_time": message.drain_time,
                "prefetch_capacity": message.prefetch_capacity,
                "max_capacity": message.max_capacity,
                "os": message.os,
                "hostname": message.hostname,
                "dir": message.dir,
                "cpu_count": message.cpu_count,
                "total_memory": message.total_memory,
            }
        case M.InterchangeFailure(exception=exception):
            legacy_form = {"type": "result", "task_id": -1, "exception": exception}
        case M.ConnectionProbe():
            legacy_form = {"type": "connection_probe"}
        case M.Heartbeat():
            legacy_form = {"type": "heartbeat"}
        case M.Drain():
            legacy_form = {"type": "drain"}
        case M.Monitoring(payload=payload):
            legacy_form = {"type": "monitoring", "payload": payload}
        case M.HeartbeatReply():
            legacy_form = HEARTBEAT_CODE
        case M.Shutdown():
            legacy_form = SHUTDOWN_CODE
        case _:
            raise TypeError(f"{type(message).__name__} has no legacy protocol form")

    return pickle.dumps(legacy_form)


def decode(data: bytes, channel: M.Channel[T]) -> T:
    if not (decoder := _CHANNEL_DECODERS.get(channel)):
        raise ProtocolError(f"Channel {channel.name!r} does not exist in legacy protocol")
    try:
        return cast(T, decoder(data))
    except Exception as e:
        raise ProtocolError(f"Malformed legacy message on {channel.name}: {e}") from e


def _interchange_to_executor(data: bytes) -> M.Message:
    obj = pickle.loads(data)
    if obj.get("type") != "result":
        raise ValueError(f"unexpected message {obj!r:.100}")
    del obj["type"]
    if obj.get("task_id") != -1:
        return msgspec.convert(obj, M.Result)
    del obj["task_id"]
    return msgspec.convert(obj, M.InterchangeFailure)


def _manager_to_interchange(data: bytes) -> M.Message:
    obj = pickle.loads(data)
    match obj.pop("type", None):
        case "connection_probe":
            return msgspec.convert(obj, M.ConnectionProbe)
        case "registration":
            return _registration(obj)
        case "heartbeat":
            return msgspec.convert(obj, M.Heartbeat)
        case "result":
            return msgspec.convert(obj, M.Result)
        case "monitoring":
            return M.Monitoring(payload=obj["payload"])
        case "drain":
            return msgspec.convert(obj, M.Drain)
        case other:
            raise ValueError(f"unexpected message type {other!r}: {obj!r:.100}")


def _interchange_to_manager(data: bytes) -> M.Message:
    if data == b"":
        return M.ConnectionProbeReply()
    match obj := pickle.loads(data):
        case int() if obj == HEARTBEAT_CODE:
            return M.HeartbeatReply()
        case int() if obj == SHUTDOWN_CODE:
            return M.Shutdown()
        case list():
            return M.Tasks(tasks=[_task(i, t) for i, t in enumerate(obj)])
        case _:
            raise ValueError(f"unexpected message {obj!r:.100}")


def _registration(fields: Dict[Any, Any]) -> M.Registration:
    defaults = {
        "packages": {},
        "worker_count": 1,
        "uid": "",
        "block_id": None,
        "start_time": 0.0,
        "prefetch_capacity": 0,
        "max_capacity": 1,
        "os": "",
        "hostname": "",
        "dir": "",
        "cpu_count": None,
        "total_memory": 0,
        "drain_time": float("inf"),
    }
    return msgspec.convert({**defaults, **fields}, M.Registration)


def _task(index: int, obj: object) -> M.Task:
    # special handling because Task and friends subclass TypedDict instead of Message
    label = f"task {index}:"
    if not isinstance(obj, dict):
        raise TypeError(f"{label} expected a dict, got {type(obj).__name__}")
    try:
        task_id, context, buffer = obj["task_id"], obj["context"], obj["buffer"]
    except KeyError as e:
        raise TypeError(f"{label} missing required key {e}") from e
    if type(task_id) is not int:
        raise TypeError(f"{label} expected an int task_id, got {type(task_id).__name__}")
    if not isinstance(context, dict):
        raise TypeError(f"{label} expected a dict context, got {type(context).__name__}")
    if not isinstance(buffer, bytes):
        raise TypeError(f"{label} expected a bytes buffer, got {type(buffer).__name__}")
    return M.Task(task_id=task_id, context=cast(M.TaskContext, context), buffer=buffer)


_CHANNEL_DECODERS = {
    M.INTERCHANGE_TO_EXECUTOR: _interchange_to_executor,
    M.MANAGER_TO_INTERCHANGE: _manager_to_interchange,
    M.INTERCHANGE_TO_MANAGER: _interchange_to_manager,
}
