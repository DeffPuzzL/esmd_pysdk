# Releasing `esmd-pysdk`

This document describes how to publish the package to TestPyPI and PyPI.

## 1) Prerequisites

- Python 3.10+
- PyPI account and API tokens
- Tools:

```bash
python -m pip install --upgrade build twine
```

## 2) Version Bump

Update `version` in `pyproject.toml` before each release.

## 3) Pre-release Checks

```bash
# Run tests
python -m pytest tests

# Build artifacts
python -m build

# Validate package metadata and distributions
python -m twine check dist/*

# Optional: local install smoke test
python -m venv .venv-release
source .venv-release/bin/activate
python -m pip install --upgrade pip
python -m pip install dist/*.whl
python -c "import esmd_pysdk; print('import ok')"
```

## 4) Publish to TestPyPI

Set credentials:

```bash
export TWINE_USERNAME="__token__"
export TWINE_PASSWORD="<TEST_PYPI_TOKEN>"
```

Upload:

```bash
python -m twine upload --repository testpypi dist/*
```

Validate installation from TestPyPI:

```bash
python -m pip install --index-url https://test.pypi.org/simple/ --extra-index-url https://pypi.org/simple esmd-pysdk
python -c "import esmd_pysdk; print('testpypi import ok')"
```

## 5) Publish to PyPI

Set credentials:

```bash
export TWINE_USERNAME="__token__"
export TWINE_PASSWORD="<PYPI_TOKEN>"
```

Upload:

```bash
python -m twine upload dist/*
```

Verify:

```bash
python -m pip install -U esmd-pysdk
python -c "import esmd_pysdk; print('pypi import ok')"
```
