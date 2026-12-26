class ConsumeRetryAfterException(Exception):  # ruff: ignore[error-suffix-on-exception-name]
    def __init__(self, delay: float) -> None:
        super().__init__(delay)
        self.delay = delay


class ConsumeStopException(Exception):  # ruff: ignore[error-suffix-on-exception-name]
    pass
