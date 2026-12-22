# SPDX-License-Identifier: Apache-2.0
"""shardnet: pure-Python asyncio network services.

The package follows the design of the C engine in this repository: each
service is a share-nothing set of workers, every connection stays on the
worker that accepted it, and per-connection memory is bounded. Everything
here uses only the Python standard library at run time.
"""

__all__ = ["__version__"]

__version__ = "0.1.0"
