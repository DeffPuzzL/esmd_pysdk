# esmd-pysdk

[中文说明](./README.md)

Asyncio-based Python driver for esmdMQ. This project lives at the repo root and is parallel to `drivers/`.

## Requirements

- Python 3.10+
- `lz4` (see `requirements.txt` or `pyproject.toml`)

## Quick Start

```bash
pip install -r requirements.txt
```

Install from PyPI:

```bash
pip install esmd-pysdk
```

Check installed SDK version:

```bash
python -c "import esmd_pysdk; print(esmd_pysdk.__version__)"
```

Producer example:

```bash
python examples/producer.py
```

Consumer example:

```bash
python examples/consumer.py
```

Query example:

```bash
python examples/query.py
```

Matrix example:

```bash
python examples/matrix.py
```

Delete example:

```bash
python examples/delete.py
```

Schedule example (DelayTime + Punctual):

```bash
python examples/schedule.py
```

## Notes

- JSON serialization is canonicalized (sorted keys, compact separators) to keep hash routing consistent with the Go driver.
- The driver uses asyncio; call APIs inside an event loop.
- Producer schedule:
  - `ScheduleMode.SERVER_TIME`: server current time (default)
  - `ScheduleMode.DELAY_TIME`: delayed delivery, value in milliseconds (for example `2000`)
  - `ScheduleMode.PUNCTUAL`: absolute-time delivery, value is a Unix millisecond timestamp (for example `int(time.time() * 1000) + 5000`)
- Consumer delay:
  - `DelayMode.BASE_SERVER`: consume based on server time (recommended default)
  - `DelayMode.IGNORE_DELAY`: ignore delay and consume immediately
  - `DelayMode.TIME_DELAY`: consume with a specified delay window (milliseconds)

## Recommended Demo Flow

```bash
# 1) write a message with a fixed index first
python examples/producer.py

# 2) run query and matrix with the same filter used by producer
python examples/query.py
python examples/matrix.py

# 3) delete data with the same condition
python examples/delete.py
```

## Release Notes

- Version is managed in `pyproject.toml` (`[project].version`).
- Release guide: `RELEASING.md` (TestPyPI -> PyPI).

Pre-release checklist:

```bash
# 1) version check
python - <<'PY'
import re
print(re.search(r'^version\\s*=\\s*\"([^\"]+)\"', open('pyproject.toml').read(), re.M).group(1))
PY

# 2) tests
python -m pytest tests

# 3) build + metadata check
python -m build
python -m twine check dist/*

# 4) install/import smoke
python -m venv .venv-release
source .venv-release/bin/activate
python -m pip install --upgrade pip
python -m pip install dist/*.whl
python -c "import esmd_pysdk; print('import ok')"
```
