from typing import TYPE_CHECKING

from faststream.exceptions import StartupValidationError

# rich_format_error expects exceptions from Typer's own version of Click.
if TYPE_CHECKING:
    from typer._click import exceptions as click_exceptions
else:
    try:
        from typer._click import exceptions as click_exceptions
    except ImportError:  # pragma: no cover - Typer < 0.26
        from click import exceptions as click_exceptions

try:
    from typer.rich_utils import rich_format_error
except ImportError:  # typer-slim ships without rich

    def rich_format_error(self: click_exceptions.ClickException) -> None:
        self.show()


def draw_startup_errors(startup_exc: StartupValidationError) -> None:
    for field in startup_exc.invalid_fields:
        rich_format_error(
            click_exceptions.BadParameter(
                message=(
                    "extra option in your application "
                    "`lifespan/on_startup` hook has a wrong type."
                ),
                param_hint=[f"--{field}"],
            ),
        )

    if startup_exc.missed_fields:
        rich_format_error(
            click_exceptions.MissingParameter(
                message=(
                    "You registered extra options in your application "
                    "`lifespan/on_startup` hook, but does not set in CLI."
                ),
                param_hint=[f"--{field}" for field in startup_exc.missed_fields],
                param_type="option",
            ),
        )
