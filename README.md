# pairwise-chat-summary-compress

## 领域

应用开发

## 主题

长对话摘要与压缩

## 说明

压缩按保留窗口、改动按锁定保留、约束按结构化保留。

## 目录

- `ai/__init__.py`
- `ai/summary.py`：15 个待实现函数，当前全部抛出 `NotImplementedError`
- `tests/test_summary.py`：15 个参数化用例
- `conftest.py`：把仓库根目录加入 `sys.path`

## 运行

```bash
python -m pytest -q
```

初始状态：15 个用例全部失败。
