"""The JSON codec behind the streams, the RPC client and the stored documents."""

from __future__ import annotations

import subprocess
import sys

import pytest

from pmcopy.utils import json_codec


def test_round_trip_is_compact_and_keeps_text_and_large_integers() -> None:
    value = {"b": [1, "é"], "a": 2**200}
    assert json_codec.dumps(value) == f'{{"b":[1,"é"],"a":{2**200}}}'
    assert json_codec.dumps(value, sort_keys=True) == f'{{"a":{2**200},"b":[1,"é"]}}'
    assert json_codec.loads(json_codec.dumps(value).encode()) == value


@pytest.mark.parametrize(
    "raw",
    ["", "{", "NaN", '{"price":Infinity}', b'"\xff"', "[" * 200_000],
    ids=["empty", "cut off", "nan", "infinity", "encoding", "depth"],
)
def test_everything_invalid_raises_one_error(raw: str | bytes) -> None:
    with pytest.raises(json_codec.JSONDecodeError):
        json_codec.loads(raw)


def test_a_number_that_is_none_is_not_written() -> None:
    with pytest.raises(ValueError):
        json_codec.dumps({"size": float("nan")})


def test_ccxt_does_not_use_orjson_either() -> None:
    """In a new process, because another test may have loaded ccxt before the bot."""

    code = (
        "import importlib, json, pmcopy, sys;"
        "names = ('ccxt.base.exchange', 'ccxt.async_support.base.ws.client');"
        "parsers = [importlib.import_module(name).json_parser for name in names];"
        "assert parsers == [json, json], parsers;"
        "assert sys.modules['orjson'] is None"
    )
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert result.returncode == 0, result.stderr
