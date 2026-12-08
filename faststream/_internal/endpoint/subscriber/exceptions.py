class ConsumeRetryAfterError(Exception):
    def __init__(self, delay: float) -> None:
        super().__init__(delay)
        self.delay = delay


class ConsumeStopError(Exception):
    pass
