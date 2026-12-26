from typing import Any

from .basic import SpecificationFactory


class TopicChannelsTestcase(SpecificationFactory):
    """One subscriber over several topics is one channel per topic, in order.

    Mixed into Kafka and Confluent only: they are the brokers whose subscriber takes
    more than one address at a declaration site.
    """

    broker_class: Any

    def test_channels_follow_declaration_order(self) -> None:
        broker = self.broker_class()

        @broker.subscriber("gamma", "alpha", "beta", no_reply=True)
        async def handle() -> None: ...

        # a document that shuffles its own channels cannot be diffed in CI
        assert list(self.get_spec(broker).to_jsonable()["channels"]) == [
            "gamma:Handle",
            "alpha:Handle",
            "beta:Handle",
        ]

    def test_a_title_prefixes_several_channels(self) -> None:
        broker = self.broker_class()

        @broker.subscriber("first", "second", title="Titled", no_reply=True)
        async def handle() -> None: ...

        # keys are unique, so a title written once per topic kept only the last
        assert list(self.get_spec(broker).to_jsonable()["channels"]) == [
            "Titled:first",
            "Titled:second",
        ]
