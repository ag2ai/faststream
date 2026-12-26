import pytest

from faststream.redis import RedisClusterBroker
from tests.asyncapi.base.v3_0_0.reply import ReplyTestcase


@pytest.mark.redis_cluster()
class TestReply(ReplyTestcase):
    broker_class = RedisClusterBroker
    reply_header = True
