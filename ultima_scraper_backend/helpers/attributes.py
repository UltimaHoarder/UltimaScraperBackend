"""Optional methods of site API objects, which differ by site and version."""

from collections.abc import Callable
from typing import Any


def bound_method(obj: object, name: str) -> Callable[..., Any] | None:
    """``obj``'s callable attribute ``name``, or None when it has none.

    ``callable(getattr(...))`` narrows to a callable returning ``object``;
    site API methods return whatever the site models, so callers get Any.
    """
    method = getattr(obj, name, None)
    return method if callable(method) else None
