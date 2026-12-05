# pairwise-chat-summary-compress

## 领域

应用开发

## 主题

长对话摘要与压缩

## 说明

压缩按保留窗口、截断按句子边界、改动按锁定保留、生成按代次等待、约束按结构化保留、摘要按版本可回溯。

## 目录

- `ai/__init__.py`
- `ai/summary.py`：15 个入口已全部实现为纯标准库的长对话摘要压缩引擎（约 2800 行）
- `tests/test_summary.py`：15 个参数化契约用例（`fn(1)` 非 None）
- `tests/test_summary_behavior.py`：66 个行为回归用例，按六类缺陷断言真实语义与证据
- `conftest.py`：把仓库根目录加入 `sys.path`
- `pytest.ini`：`pythonpath = .`，任意工作目录调用 pytest 均可导入 `ai`

## 运行

```bash
python -m pytest -q                      # 15 契约 + 66 行为用例，81 passed
python /home/zhangfeng/feedback/summary_selfcheck/behavior_check.py
                                         # 独立标准库自检，104 项 ALL PASS
python3 ai/summary.py check              # 15 入口 fn(1) 冒烟，JSON 输出
python3 ai/summary.py audit              # 9 阶段审计
python3 ai/summary.py replay             # 24 事件规范回放
python3 ai/summary.py load               # 内置 80 轮语料与配置
```

初始状态：15 个用例全部失败（`NotImplementedError`）。

## 实现与自检

`ai/summary.py` 内置一条 **80 轮确定性对话时间线**（人物：林晚晴/陈默/周舟/何苗/赵启航；
关键数字：128 万、12,400 篇、300ms、268ms、5000 QPS、240/246 条、cursor 每页 50 条、
日期 2026-12-20 → 用户锁定 2026-12-25、合同号 BD-2026-017），并把六个缺陷编进同一条
**24 事件因果脚本**（`CANONICAL_EVENTS`），`replay_summary` 可事件溯源重放并输出逐事件
迁移、六项需求核验与计数。六个修复均为真实语义而非返回桩数据：

| 症状 | 入口 | 修复语义 |
| --- | --- | --- |
| 八十轮后压缩把最近三轮也压进去，用户刚说的话被概括成一句 | `sum_keep_window` | `KEEP_WINDOW_ROUNDS=3`：每次压缩只处理窗口外的 77 轮，r78-r80 以原文窗口进入每个版本的 `window_rounds` 与模型上下文；字典 `{"keep_window": n}` 可改窗口 |
| 摘要按固定字数截断，人名「林晚晴」被切成「林晚」、数字「128 万」被切成「12」 | `sum_sentence_cut` | 扫描式句子切分（保留 `。！？；…!?;` 边界，不误切 `1.2MB`/日期中的点）；预算内整句贪心、超长句退到子句边界、最后做数字 token 安全硬切，省略号计入预算；`truncate_report` 同时给出旧 `text[:n]` 切片的腰斩探针对照 |
| 用户手动改的结论下一轮自动压缩被覆盖 | `sum_lock_edit` | 用户编辑经 `SummaryEngine.user_edit` 登记 `Lock`（`lock-deadline` 锁定 `conclusion:deadline`/`C-DEADLINE`）并产生 `author=user` 新版本；`apply_locks_to_payload` 在每次自动生成时把锁定文本逐字合并，v2-v9 六个版本均携带同一锁定结论 |
| 摘要后台异步生成，旧代次晚到覆盖新摘要，回答答非所问 | `sum_gen_wait` | `GenerationManager` 维护单调 epoch：`start` 递增代次，`deliver` 仅接受当前最新代次，旧代次返回 `generation_superseded` 且不动当前版本，重复结果返回 `duplicate_result`；规范脚本 3 代次中 2 个旧结果被拒、仅 `gen-3` 应用，问答基于最新版本命中 r78 的 cursor 决定 |
| 多轮压缩后摘要越来越短，早期约束全部丢失、模型违反最初设定 | `sum_constraint_struct` | `extract_constraints` 把早期设定抽成 7 条结构化约束（代号/截止/预算/负责人/数据本地化/浏览器基线/回归下限），首次出现钉住、后续提及只记观测；每个摘要版本完整快照约束表，8 次连续压缩后 7/7 保留，锁定日期链稳定；旧管线 `legacy_erode_constraints` 8 轮固定截断后仅剩 C-CODE，附带合规风险清单 |
| 摘要被原地覆盖，无法回溯 | `sum_version_back` | `SummaryStore` 版本只追加，每版本含 `parent/prev_hash/hash` 哈希链；`verify_chain` 可检出篡改；`diff` 比较版本字段；`rollback_to` 不删历史而是复制目标快照产生 `author=rollback` 的新版本（规范脚本 v4 → v8），回滚后约束表/锁/事实一并恢复 |

九个生命周期入口：`load_summary`（内置语料/配置，或 `{"path": ...}` 加载 JSON 轮次包，
缺失文件返回结构化错误）、`build_summary`（24 事件流水线 + 六场景证据汇总）、
`render_summary`（Markdown + 模型上下文 + 关键标记）、`validate_summary`
（规范版本 7 项检查 + 12 个坏摘要探针全拒 + 坏配置 `ok=False`）、`metrics_summary`
（锁定计数：80/3/77、7 约束、10 事实、9 版本、3 代次、2 拒绝等）、`audit_summary`
（9 阶段严格顺序全 ok）、`fallback_summary`（20 个垃圾探针电池全安全 +
`{"error": ...}` 错误降级态含「重试」按钮）、`determinism_summary`（三次快照
SHA-256 一致、跨调用稳定）、`replay_summary`（规范脚本或自定义事件列表/字典，
坏事件记失败但不中断）。

所有 15 个入口均 `*args, **kwargs` 容错，垃圾输入（None/数字/字符串/对象/嵌套垃圾/
坏路径/坏配置）不抛异常，返回结果全部可 JSON 序列化；规范路径无墙钟/随机数，
两次调用哈希一致。模块还提供 CLI：`python3 ai/summary.py {check,audit,replay,load,metrics}`。

验证结果：

```bash
python -m pytest -q
# 81 passed（15 契约 + 66 行为）

python3 -I /home/zhangfeng/feedback/summary_selfcheck/behavior_check.py
# PASS=104 FAIL=0 / ALL PASS
```
