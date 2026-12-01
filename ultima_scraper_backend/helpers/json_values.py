"""Type guards for decoded JSON, whose shape is only known at runtime.

``isinstance(value, dict)`` narrows an ``Any`` to ``dict[Unknown, Unknown]``;
these guards narrow to the JSON shapes instead: objects have string keys and
arbitrary values, arrays hold arbitrary values.
"""

from collections.abc import AsyncGenerator, Mapping
from typing import Any, TypeIs


def is_json_object(value: object) -> TypeIs[dict[str, Any]]:
    """True when ``value`` is a decoded JSON object."""
    return isinstance(value, dict)


def is_json_array(value: object) -> TypeIs[list[Any]]:
    """True when ``value`` is a decoded JSON array."""
    return isinstance(value, list)


def is_mapping(value: object) -> TypeIs[Mapping[Any, Any]]:
    """True for any mapping; its key and value types are unknown at runtime."""
    return isinstance(value, Mapping)


def is_dict(value: object) -> TypeIs[dict[Any, Any]]:
    """True for any dict; unlike ``is_json_object`` its keys may be any type."""
    return isinstance(value, dict)


def is_item_collection(
    value: object,
) -> TypeIs[list[Any] | tuple[Any, ...] | set[Any] | frozenset[Any]]:
    """True for a list, tuple, set or frozenset of items of unknown type."""
    return isinstance(value, list | tuple | set | frozenset)


def is_item_sequence(value: object) -> TypeIs[list[Any] | tuple[Any, ...]]:
    """True for a list or tuple of payload items of unknown type."""
    return isinstance(value, list | tuple)


def json_object(value: object) -> dict[str, Any]:
    """``value`` when it is a JSON object, else an empty object."""
    return value if is_json_object(value) else {}


def json_array(value: object) -> list[Any]:
    """``value`` when it is a JSON array, else an empty array."""
    return value if is_json_array(value) else []


def is_async_generator(value: object) -> TypeIs[AsyncGenerator[Any, Any]]:
    """True for an async generator, such as an API client's item stream."""
    return isinstance(value, AsyncGenerator)
