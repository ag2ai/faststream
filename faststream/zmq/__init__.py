from importlib.util import find_spec

from faststream.zmq.config import ZMQPattern

try:
    from faststream.zmq.annotations import ZMQMessage
    from faststream.zmq.broker.broker import ZMQBroker
    from faststream.zmq.broker.router import (
        PubSubRouter,
        PushPullRouter,
        ReqRepRouter,
        ZMQRoute,
    )
    from faststream.zmq.testing import TestZMQBroker
except ImportError as exc:
    if find_spec("zmq") is not None:
        raise
    msg = "Install ZeroMQ support with: pip install 'faststream[zmq]'"
    raise ImportError(msg) from exc

__all__ = (
    "PubSubRouter",
    "PushPullRouter",
    "ReqRepRouter",
    "TestZMQBroker",
    "ZMQBroker",
    "ZMQMessage",
    "ZMQPattern",
    "ZMQRoute",
)
