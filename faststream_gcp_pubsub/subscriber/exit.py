"""Ending an app with the error of a subscriber that stopped for good."""

from typing import TYPE_CHECKING
from weakref import WeakKeyDictionary

if TYPE_CHECKING:
    from faststream._internal.application import Application

__all__ = ("exit_with_error",)

# The errors an app exits with, held until its shutdown has run.
_ERRORS: "WeakKeyDictionary[Application, list[Exception]]" = WeakKeyDictionary()


def exit_with_error(app: "Application", exc: Exception) -> None:
    """Shut the app down gracefully, then raise ``exc`` from its ``run()``.

    ``app.exit()`` alone ends ``run()`` normally and the process with status 0, which reads as
    a deliberate stop. The error is raised by a hook that runs after every other shutdown
    step, so the other subscribers still settle their work first, and ``faststream run`` or
    the caller of ``app.run()`` ends with a failure.
    """
    errors = _ERRORS.get(app)
    if errors is None:
        errors = _ERRORS[app] = []

        async def raise_subscriber_error() -> None:
            # Taken once: an app run again in the same process starts with no error.
            if failed := _ERRORS.pop(app, None):
                raise failed[0]

        app.after_shutdown(raise_subscriber_error)
    errors.append(exc)
    app.exit()
