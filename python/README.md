# shardnet for Python

Pure-Python asyncio network services, built in the same share-nothing
style as the C engine in this repository. Everything runs on the Python
standard library (3.11+); the development tools are the only
dependencies.

```bash
cd python
uv sync                      # create .venv with the dev tools
uv run shardnet --help       # list the services
uv run pytest                # run the test suite
uv run ruff check . && uv run ruff format --check . && uv run mypy
```

## Layout

```
src/shardnet/common/   shared building blocks: config, logging, histogram,
                       units, socket helpers, service lifecycle
src/shardnet/cli.py    the `shardnet` command; one subcommand per service
tests/                 pytest suites, one directory per package
docs/                  one guide per service
```
