import pytest
import zmq.asyncio

from faststream.zmq import annotations
from tests.brokers.base.driver_annotations import DriverAnnotationTestcase
from tests.brokers.zmq.basic import ZMQMemoryTestcaseConfig


@pytest.mark.zmq()
class TestDriverAnnotations(ZMQMemoryTestcaseConfig, DriverAnnotationTestcase):
    driver_class = zmq.asyncio.Socket
    driver_path = "zmq.asyncio.Socket"
    context_annotation = annotations.Socket
    annotation_import = "from faststream.zmq.annotations import Socket"
