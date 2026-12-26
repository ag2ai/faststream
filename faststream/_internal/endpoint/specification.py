from typing import Generic

from typing_extensions import TypeVar as TypeVar313

from faststream._internal.configs import BrokerConfigType_co
from faststream._internal.configs.specification import SpecificationConfig

T_SpecificationConfig = TypeVar313(
    "T_SpecificationConfig",
    bound=SpecificationConfig,
    default=SpecificationConfig,
)


class EndpointSpecification(Generic[BrokerConfigType_co, T_SpecificationConfig]):
    """What a Subscriber's and a Publisher's Specification have in common.

    Both document an endpoint from the same two configs: the composition the
    endpoint reads through and the endpoint's own, and one rule decides whether
    the document lists it at all.
    """

    __slots__ = (
        "_outer_config",
        "config",
    )

    def __init__(
        self,
        _outer_config: "BrokerConfigType_co",
        specification_config: "T_SpecificationConfig",
    ) -> None:
        self.config = specification_config
        self._outer_config = _outer_config

    @property
    def include_in_schema(self) -> bool:
        return bool(
            self._outer_config.include_in_schema and self.config.include_in_schema,
        )
