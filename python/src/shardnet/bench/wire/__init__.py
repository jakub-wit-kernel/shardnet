# SPDX-License-Identifier: Apache-2.0
"""Minimal protocol clients used to generate load.

Each submodule implements :class:`~shardnet.bench.wire.base.Codec` for one
protocol. They are written for the load generator only: requests are
prebuilt where possible and parsers count replies without materialising
bodies.
"""

from __future__ import annotations
