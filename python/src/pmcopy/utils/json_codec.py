"""Compact, strict JSON on top of the standard library.

It replaces ``orjson``, whose releases up to 3.13.0 can swap one object key for another while
reading (GHSA-8w9h-qcf8-jg86) and write past a buffer (GHSA-x24x-6cph-g679), with no fixed
release. The bot decides about money from what it reads here, so correctness comes before speed.
"""

from __future__ import annotations

import json
from json import JSONDecodeError
from typing import Any, NoReturn


def _reject_constant(name: str) -> NoReturn:
    raise JSONDecodeError(f"{name} is not JSON", name, 0)


def loads(raw: str | bytes | bytearray) -> Any:
    """Decode one JSON document; anything invalid raises ``JSONDecodeError``."""

    try:
        return json.loads(raw, parse_constant=_reject_constant)
    except UnicodeDecodeError as exc:
        raise JSONDecodeError("invalid text encoding", "", 0) from exc
    except RecursionError as exc:
        raise JSONDecodeError("nested too deeply", "", 0) from exc


def dumps(value: Any, *, sort_keys: bool = False) -> str:
    """Encode without spaces. ``NaN`` and infinity raise ``ValueError``."""

    return json.dumps(
        value,
        ensure_ascii=False,
        allow_nan=False,
        separators=(",", ":"),
        sort_keys=sort_keys,
    )


__all__ = ["JSONDecodeError", "dumps", "loads"]
