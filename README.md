# esmd-pysdk

[English README](./README.en.md)

基于 asyncio 的 esmdMQ Python 驱动。该项目位于仓库根目录，与 `drivers/` 平级。

## 环境要求

- Python 3.10+
- `lz4`（见 `requirements.txt` 或 `pyproject.toml`）

## 快速开始

```bash
pip install -r requirements.txt
```

从 PyPI 安装：

```bash
pip install esmd-pysdk
```

查看已安装 SDK 版本：

```bash
python -c "import esmd_pysdk; print(esmd_pysdk.__version__)"
```

生产示例：

```bash
python examples/producer.py
```

消费示例：

```bash
python examples/consumer.py
```

查询示例：

```bash
python examples/query.py
```

矩阵查询示例：

```bash
python examples/matrix.py
```

删除示例：

```bash
python examples/delete.py
```

定时投递示例（DelayTime + Punctual）：

```bash
python examples/schedule.py
```

## 说明

- JSON 序列化使用规范化输出（键排序、紧凑分隔符），保证与 Go 驱动的哈希路由一致。
- 驱动基于 asyncio，请在事件循环中调用相关 API。
- Producer 的 schedule：
  - `ScheduleMode.SERVER_TIME`：服务端当前时间（默认）
  - `ScheduleMode.DELAY_TIME`：延迟投递，参数单位为毫秒（例如 `2000`）
  - `ScheduleMode.PUNCTUAL`：绝对时间投递，参数为 Unix 毫秒时间戳（例如 `int(time.time() * 1000) + 5000`）
- Consumer 的 delay：
  - `DelayMode.BASE_SERVER`：基于服务端时间消费（推荐默认）
  - `DelayMode.IGNORE_DELAY`：忽略延迟立即消费
  - `DelayMode.TIME_DELAY`：指定延迟窗口（毫秒）

## 推荐演示流程

```bash
# 1) 先写入一条固定索引数据
python examples/producer.py

# 2) 查询和矩阵查询（使用与 producer 一致的 filter）
python examples/query.py
python examples/matrix.py

# 3) 删除同一条件下的数据
python examples/delete.py
```

## 发布说明

- 版本由 `pyproject.toml` 中 `[project].version` 管理。
- 发布指引见 `RELEASING.md`（TestPyPI -> PyPI）。

发布前检查：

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
