"""pmcopy — Polymarket copy-trading bot application namespace.

Single top-level package introduced by the standalone refactor (Task 18).
Every former flat top-level package and module lives under here:
``pmcopy.app``, ``pmcopy.bootstrap``, ``pmcopy.bot_cli``,
``pmcopy.services``, ... No forwarding shims remain at the old flat paths.

Entry points:

* console script: ``pmcopy`` -> ``pmcopy.bot_cli.main:main``
* ``python -m pmcopy`` -> :mod:`pmcopy.__main__` -> :mod:`pmcopy.bot_cli.main`
"""

from __future__ import annotations

import sys

# ccxt installs orjson and prefers it, but every orjson release up to 3.13.0 can swap object keys
# while reading (GHSA-8w9h-qcf8-jg86) and corrupt memory while writing (GHSA-x24x-6cph-g679), and
# there is no fixed one. ``None`` makes its import fail, and ccxt then uses the standard library.
# ``pmcopy.utils.json_codec`` does the same for the bot's own code.
sys.modules.setdefault("orjson", None)  # type: ignore[arg-type]
