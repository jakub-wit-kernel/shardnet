# SPDX-License-Identifier: Apache-2.0
"""``python -m shardnet`` runs the same CLI as the ``shardnet`` script."""

import sys

from .cli import main

sys.exit(main())
