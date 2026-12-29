class ConsumeRetryAfterException(Exception):  # ruff: ignore[exception-class-without-error-suffix]
    def __init__(self, delay: float) -> None:
        super().__init__(delay)
        self.delay = delay


class ConsumeStopException(Exception):  # ruff: ignore[exception-class-without-error-suffix]
    pass
