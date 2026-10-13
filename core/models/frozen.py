"""Read-only containers for collected evidence (SPEC L1: evidence is immutable after collection).

``FrozenDict`` and ``FrozenList`` are ``dict`` / ``list`` subclasses, so ``isinstance`` checks, JSON
serialisation and equality behave exactly as before; every mutating method raises ``TypeError``. Copying
builds a new frozen container (deep copies are frozen too); a changed item is a new item via ``model_copy``.
"""

from typing import Any, NoReturn

_MESSAGE = "evidence is immutable after collection"


def _refuse(*_: Any, **__: Any) -> NoReturn:
    raise TypeError(_MESSAGE)


class FrozenDict(dict):  # type: ignore[type-arg]
    __setitem__ = __delitem__ = clear = pop = popitem = setdefault = update = __ior__ = _refuse  # type: ignore[assignment]

    def __copy__(self) -> "FrozenDict":
        return self

    def __deepcopy__(self, memo: dict[int, Any]) -> "FrozenDict":
        from copy import deepcopy
        return FrozenDict({k: deepcopy(v, memo) for k, v in self.items()})

    def __reduce__(self) -> tuple[Any, ...]:
        return (FrozenDict, (dict(self),))


class FrozenList(list):  # type: ignore[type-arg]
    __setitem__ = __delitem__ = __iadd__ = __imul__ = _refuse  # type: ignore[assignment]
    append = extend = insert = remove = pop = clear = sort = reverse = _refuse  # type: ignore[assignment]

    def __copy__(self) -> "FrozenList":
        return self

    def __deepcopy__(self, memo: dict[int, Any]) -> "FrozenList":
        from copy import deepcopy
        return FrozenList(deepcopy(v, memo) for v in self)

    def __reduce__(self) -> tuple[Any, ...]:
        return (FrozenList, (list(self),))


def freeze(value: Any) -> Any:
    """A deeply read-only view of JSON-like data (dicts, lists, tuples, scalars)."""
    if isinstance(value, dict):
        return FrozenDict({k: freeze(v) for k, v in value.items()})
    if isinstance(value, list):
        return FrozenList(freeze(v) for v in value)
    if isinstance(value, tuple):
        return tuple(freeze(v) for v in value)
    return value
