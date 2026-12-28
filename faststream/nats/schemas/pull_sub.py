from typing import Generic, Literal, Optional, Union, overload

from typing_extensions import TypeVar

# Carries `batch` in the type, so `subscriber(pull_sub=PullSub(batch=True))`
# resolves to the batch subscriber instead of a Union of both.
BatchT_co = TypeVar("BatchT_co", bound=bool, default=bool, covariant=True)


class PullSub(Generic[BatchT_co]):
    """A class to represent a NATS pull subscription.

    Args:
        batch_size (int): Target batch size with `batch=True`; maximum messages per request
            with `batch=False` (default is `1`).
        timeout (:obj:`float`, optional): Maximum time in seconds to collect a batch with
            `batch=True`; timeout per request with `batch=False`. `None` waits until the batch
            is full with `batch=True` (default is `5.0`).
        batch (bool): Whether to propagate consuming batch as iterable object to your handler (default is `False`).
        min_ack_pending (:obj:`int`, optional): Deliver messages when ack_pending >= min_ack_pending.
        min_pending (:obj:`int`, optional): Deliver messages when num_pending >= min_pending.
        priority (:obj:`int`, optional): Priority of this request from 0 (highest) to 9.
            Requires ``PriorityPolicy.PRIORITIZED``
    """

    __slots__ = (
        "batch",
        "batch_size",
        "min_ack_pending",
        "min_pending",
        "priority",
        "timeout",
    )

    @overload
    def __init__(
        self: "PullSub[Literal[False]]",
        batch_size: int = 1,
        timeout: float | None = 5.0,
        batch: Literal[False] = False,
        min_pending: int | None = None,
        min_ack_pending: int | None = None,
        priority: int | None = None
    ) -> None: ...

    @overload
    def __init__(
        self: "PullSub[Literal[True]]",
        batch_size: int = 1,
        timeout: float | None = 5.0,
        batch: Literal[True] = ...,
        min_pending: int | None = None,
        min_ack_pending: int | None = None,
        priority: int | None = None
    ) -> None: ...

    @overload
    def __init__(
        self: "PullSub[bool]",
        batch_size: int = 1,
        timeout: float | None = 5.0,
        batch: bool = ...,
        min_pending: int | None = None,
        min_ack_pending: int | None = None,
        priority: int | None = None
    ) -> None: ...

    def __init__(
        self,
        batch_size: int = 1,
        timeout: float | None = 5.0,
        batch: bool = False,
        min_pending: int | None = None,
        min_ack_pending: int | None = None,
        priority: int | None = None
    ) -> None:
        if batch_size < 1:
            message = "You must specify a positive `batch_size`."
            raise ValueError(message)
        if timeout is not None and timeout <= 0:
            message = "You must specify a positive `timeout` or None."
            raise ValueError(message)
        if min_pending is not None and min_pending < 1:
            message = "You must specify a positive `min_pending`."
            raise ValueError(message)
        if min_ack_pending is not None and min_ack_pending < 1:
            message = "You must specify a positive `min_ack_pending`."
            raise ValueError(message)
        if priority is not None and not 0 <= priority <= 9:
            message = "The priority should fall within the range from 0 to 9."
            raise ValueError(message)

        self.batch_size = batch_size
        self.batch = batch
        self.timeout = timeout
        self.min_pending = min_pending
        self.min_ack_pending = min_ack_pending
        self.priority = priority

    @overload
    @classmethod
    def validate(cls, value: Literal[True]) -> "PullSub": ...

    @overload
    @classmethod
    def validate(cls, value: Literal[False]) -> None: ...

    @overload
    @classmethod
    def validate(cls, value: "PullSub") -> "PullSub": ...

    @overload
    @classmethod
    def validate(cls, value: Union[bool, "PullSub"]) -> Optional["PullSub"]: ...

    @classmethod
    def validate(cls, value: Union[bool, "PullSub"]) -> Optional["PullSub"]:
        if value is True:
            return PullSub()
        if value is False:
            return None
        return value
