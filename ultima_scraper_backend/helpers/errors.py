"""Exceptions for values of the wrong type that keep their historic catch class.

A check such as ``isinstance(payload, dict)`` failing is a type error, but
callers already catch the ValueError or RuntimeError these sites raised. Each
class below is both, so ``except TypeError`` and the existing handlers match.
"""


class InvalidValueTypeError(TypeError, ValueError):
    """A decoded or supplied value has the wrong type."""


class UnsupportedObjectError(TypeError, RuntimeError):
    """An object lacks the type or capability an operation requires."""
