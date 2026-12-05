"""长对话摘要压缩六项修复的行为回归测试。

与 ``tests/test_summary.py`` 的契约测试（只断言 fn(1) 非 None）不同，
本文件按用户描述的六类缺陷逐条断言真实语义与证据，所有数值均来自
``ai/summary.py`` 的确定性内置 80 轮时间线。

运行：``python -m pytest tests/test_summary_behavior.py -q``
"""

import json
import subprocess
import sys
from pathlib import Path

import pytest

import ai.summary as mod

REPO = Path(__file__).resolve().parents[1]

ENTRIES = mod.ENTRY_NAMES
SCENARIOS = mod.SCENARIO_NAMES


# ---------------------------------------------------------------------------
# 0. 契约入口
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("name", ENTRIES)
def test_every_entry_returns_ok_dict_on_one(name):
    result = getattr(mod, name)(1)
    assert isinstance(result, dict)
    assert result.get("ok") is True, result


@pytest.mark.parametrize("name", SCENARIOS)
def test_six_scenarios_all_checks_pass(name):
    report = getattr(mod, name)(1)
    assert report["fix_verified"] is True
    assert report["checks_total"] == report["checks_passed"]
    assert report["checks_total"] >= 6
    assert all(c["ok"] for c in report["checks"])
    assert report["canonical"], "固定侧必须有证据"
    assert report["legacy"], "每个场景都应给出旧实现对照证据"


@pytest.mark.parametrize("name", ENTRIES)
def test_all_entry_results_json_serializable(name):
    result = getattr(mod, name)(1)
    json.dumps(result, ensure_ascii=False)  # 不抛即通过


def test_entries_tolerate_garbage_without_raising():
    garbage = [None, 0, -1, "junk", object(), [1, 2, 3], {"x": [None, object()]},
               [None, "junk", 123], {"events": [None, 123]},
               {"path": "/nonexistent/summary_xyz/missing.json"},
               {"max_chars": "wide"}, {"keep_window": 0}, {"error": "断网"}]
    for name in ENTRIES:
        if name == "fallback_summary":
            continue  # 兜底电池在 test_fallback_battery_and_error_state 专项覆盖
        fn = getattr(mod, name)
        for g in garbage:
            result = fn(g)
            assert isinstance(result, dict), (name, g)
            json.dumps(result, ensure_ascii=False, default=str)
    # fallback 入口自身对垃圾参数也只返回结构化报告
    for g in (None, object(), [1, 2], {"a": object()}):
        r = mod.fallback_summary(g)
        assert isinstance(r, dict) and r.get("all_safe") is True


# ---------------------------------------------------------------------------
# 1. 压缩按保留窗口
# ---------------------------------------------------------------------------

def test_keep_window_canonical_evidence():
    r = mod.sum_keep_window(1)
    c = r["canonical"]
    assert c["keep_window_rounds"] == 3
    assert c["window_ids"] == [78, 79, 80]
    assert c["compressed_round_count"] == 77
    texts = {w["seq"]: w["text"] for w in c["window_rounds"]}
    assert "next_cursor" in texts[78] and "每页 50 条" in texts[78]
    assert "陈默" in texts[78] and "12 月 10 日" in texts[78]
    # 窗口三轮与规范语料逐字一致
    for seq in (78, 79, 80):
        assert texts[seq] == mod.CANONICAL_ROUNDS[seq - 1]["text"]
    ans = c["answer"]
    assert ans["used_version"] == 1
    assert "cursor" in ans["answer"].lower() and "50" in ans["answer"]
    # 旧实现无窗口、尾部令牌全丢、问答错误
    assert r["legacy"]["window_rounds_kept"] == 0
    assert not any(r["legacy"]["tail_token_presence"].values())
    assert r["legacy"]["answer"]["correct"] is False


def test_keep_window_engine_direct_and_custom():
    eng = mod.SummaryEngine(install_canonical_lock=False)
    v = eng.compress(through=80, keep_window=3)
    assert v["window_ids"] == [78, 79, 80]
    assert len(v["window_rounds"]) == 3
    ctx = mod.build_model_context(v)
    assert "r78 林晚晴" in ctx and "next_cursor" in ctx
    r = mod.sum_keep_window({"keep_window": 5})
    assert r["custom"]["ok"] is True
    assert r["custom"]["window_ids"] == [76, 77, 78, 79, 80]
    # 垃圾字典/对象仍跑规范场景
    assert mod.sum_keep_window(object())["fix_verified"] is True


# ---------------------------------------------------------------------------
# 2. 截断按句子边界
# ---------------------------------------------------------------------------

def test_sentence_splitting_preserves_terminators():
    assert mod.split_sentences("第一句完整。第二句带数字128万！第三句？") == [
        "第一句完整。", "第二句带数字128万！", "第三句？"]
    assert mod.split_sentences("") == []


def test_sentence_boundary_golden_cuts():
    rep = mod.truncate_report(mod.CUT_GOLDEN_TEXT, 12)
    assert rep["output"] == "北斗项目已启动。…"
    assert rep["boundary"] == "sentence"
    assert rep["output_length"] <= 12
    assert mod.truncate_by_sentence("短句。", 20) == "短句。"


def test_legacy_fixed_slice_splits_name_and_number():
    rep = mod.truncate_report("林晚晴确认结论。", 30, legacy_char_limit=2)
    assert rep["legacy"]["output"] == "林晚…"
    assert rep["legacy"]["splits_name"] is True
    assert rep["legacy"]["broken_names"] == ["林晚晴"]
    # 固定侧预算充足时不切
    assert rep["output"] == "林晚晴确认结论。"

    long = mod.CUT_LONG_TEXT
    name_cut = mod.truncate_report(long, 80, legacy_char_limit=long.find("陈默") + 1)
    assert name_cut["legacy"]["splits_name"] is True
    num_cut = mod.truncate_report(long, 80, legacy_char_limit=long.find("128") + 1)
    assert num_cut["legacy"]["splits_number"] is True


def test_truncation_length_invariant_battery():
    samples = (mod.CUT_GOLDEN_TEXT, mod.CUT_LONG_TEXT,
               "中文标题超长：中英文混排 MixedTitle 截断测试。" * 2,
               "组合符与👨‍👩‍👧‍👦家庭序列也要完整。")
    for sample in samples:
        for w in (1, 2, 3, 6, 10, 16, 24, 40, 80):
            out = mod.truncate_by_sentence(sample, w)
            assert len(out) <= w, (w, out)


def test_sentence_cut_scenario_and_custom():
    r = mod.sum_sentence_cut(1)
    assert r["fix_verified"] is True
    assert r["canonical"]["battery_all_within_limit"] is True
    assert r["legacy"]["all_probes_split"] is True
    custom = mod.sum_sentence_cut({"text": "abc", "max_chars": 5})["custom"]
    assert custom["output"] == "abc" and custom["ok"] is True


# ---------------------------------------------------------------------------
# 3. 改动按锁定保留
# ---------------------------------------------------------------------------

def test_lock_edit_scenario_evidence():
    r = mod.sum_lock_edit(1)
    c = r["canonical"]
    assert c["locked_text"] == mod.LOCK_DEADLINE_TEXT
    carry = c["versions_carrying_lock"]
    for v in (2, 3, 4, 5):
        assert carry[v] is True
    assert c["answer"]["answer"] == mod.LOCK_DEADLINE_TEXT
    assert r["legacy"]["user_conclusion_overwritten"] is True
    assert r["legacy"]["user_text_kept_after_next_compression"] is False


def test_lock_engine_flow_survives_repeated_compression():
    eng = mod.SummaryEngine(install_canonical_lock=False)
    eng.compress(through=70)                       # v1 无锁
    eng.user_edit(mod.LOCK_DEADLINE_TARGET, mod.LOCK_DEADLINE_TEXT,
                  lock_id=mod.LOCK_DEADLINE_ID, seq=71, through=71)  # v2
    for _ in range(3):
        eng.compress(through=80)                  # v3-v5 自动压缩
    for v in eng.store.versions[1:]:
        hit = [c for c in v["conclusions"]
               if c["id"] == mod.LOCK_DEADLINE_TARGET]
        assert hit and hit[0]["text"] == mod.LOCK_DEADLINE_TEXT
        assert hit[0]["locked"] is True
    md = mod.render_markdown(eng.store.current)
    assert mod.LOCK_DEADLINE_TEXT in md
    assert eng.table.get("C-DEADLINE")["effective_value"] == "2026-12-25"
    # 旧实现对照：单槽覆盖
    leg = mod.LegacySummaryPipeline()
    leg.slot = mod.LOCK_DEADLINE_TEXT
    leg.overwrite_with_auto("首期上线日期为 2026-12-20。")
    assert mod.LOCK_DEADLINE_TEXT not in leg.slot


def test_lock_edit_custom_dict():
    r = mod.sum_lock_edit({"text": "自定义锁定结论X：上线改为 2027-01-01。"})
    assert r["custom"]["ok"] is True
    assert r["custom"]["persisted"] is True


# ---------------------------------------------------------------------------
# 4. 生成按代次等待
# ---------------------------------------------------------------------------

def test_gen_wait_scenario_race():
    r = mod.sum_gen_wait(1)
    c = r["canonical"]
    assert c["deliver_gen2"]["applied"] is True
    assert c["deliver_gen2"]["version"] == 2
    assert c["deliver_gen1_late"]["applied"] is False
    assert c["deliver_gen1_late"]["reason"] == "generation_superseded"
    assert c["answer_after"]["used_generation"] == "gen-2"
    assert "next_cursor" in c["answer_after"]["answer"]
    probe = c["three_gen_probe"]
    assert [d["reason"] for d in probe["rejected"]] == [
        "generation_superseded", "generation_superseded"]
    assert probe["applied_last"]["applied"] is True
    assert r["legacy"]["answer"]["correct"] is False


def test_generation_manager_epoch_strict_engine_direct():
    eng = mod.SummaryEngine(install_canonical_lock=True)
    eng.compress(through=77)
    g1 = eng.gens.start(through=70, label="gen-1")
    g2 = eng.gens.start(through=80, label="gen-2")
    assert g1["epoch"] == 1 and g2["epoch"] == 2
    ok2 = eng.gens.deliver("gen-2", through=80)
    assert ok2["applied"] and eng.store.current["version"] == ok2["version"]
    cur_v = eng.store.current["version"]
    late = eng.gens.deliver("gen-1", through=70)
    assert late["applied"] is False and late["reason"] == "generation_superseded"
    assert eng.store.current["version"] == cur_v  # 旧结果没有覆盖
    # 重复投递幂等拦截
    dup = eng.gens.deliver("gen-2", through=80)
    assert dup["reason"] == "duplicate_result"
    # 回答基于最新代次版本
    a = eng.answer_question("最新的搜索分页决定是什么？")
    assert a["used_generation"] == "gen-2" and "50" in a["answer"]


def test_gen_wait_custom_n():
    r = mod.sum_gen_wait({"generations": 4})
    assert r["custom"]["ok"] is True
    assert r["custom"]["rejected"] == 3
    assert r["custom"]["applied"] == ["gen-4"]


# ---------------------------------------------------------------------------
# 5. 约束按结构化保留
# ---------------------------------------------------------------------------

CONSTRAINT_IDS = ["C-CODE", "C-DEADLINE", "C-BUDGET", "C-OWNERS",
                  "C-DATA", "C-BROWSER", "C-QA"]


def test_constraint_extraction_canonical():
    cs = mod.extract_constraints(mod.CANONICAL_ROUNDS)
    assert [c["id"] for c in cs] == CONSTRAINT_IDS
    by = {c["id"]: c for c in cs}
    assert by["C-CODE"]["value"] == "北斗"
    assert by["C-DEADLINE"]["value"] == "2026-12-20"
    assert by["C-BUDGET"]["value"] == 1_280_000
    assert by["C-BROWSER"]["value"]["chrome_min"] == 120
    assert by["C-QA"]["value"] == 240


def test_constraint_struct_scenario_and_erosion():
    r = mod.sum_constraint_struct(1)
    c = r["canonical"]
    assert c["chain_constraint_counts"] == [7] * 8
    assert c["deadline_effective_chain"] == ["2026-12-25"] * 8
    # 相对未锁定抽取基线：6 条原样保留，C-DEADLINE 因用户锁定走 changed（覆盖语义）
    pres = c["preservation"]
    assert pres["missing"] == []
    assert pres["preserved"] == 6
    assert len(pres["changed"]) == 1
    ch = pres["changed"][0]
    assert ch["id"] == "C-DEADLINE"
    assert "2026-12-25" in (ch["from"], ch["to"])
    leg = r["legacy"]
    assert leg["constraints_survived"] == 1
    assert leg["survived_ids"] == ["C-CODE"]
    assert "C-DATA" in leg["lost_ids"] and "C-QA" in leg["lost_ids"]
    assert len(leg["compliance_risks"]) >= 5
    # 主题问答全部命中结构化约束
    answers = c["topic_answers"]
    assert "北斗" in answers["代号"]["answer"]
    assert "2026-12-25" in answers["上线日期"]["answer"]
    assert "128" in answers["预算"]["answer"]
    assert "陈默" in answers["负责人"]["answer"]
    assert "本地化" in answers["数据"]["answer"]
    assert "Chrome 120" in answers["浏览器"]["answer"]
    assert "240" in answers["回归"]["answer"]
    assert mod.sum_constraint_struct({"passes": 5})["custom"]["ok"] is True


def test_constraint_table_lock_and_snapshot():
    table = mod.ConstraintTable(mod.extract_constraints(mod.CANONICAL_ROUNDS))
    table.apply_lock(mod.LOCK_DEADLINE_ID, "C-DEADLINE",
                      mod.LOCK_DEADLINE_TEXT, "2026-12-25")
    snap = table.snapshot()
    assert len(snap) == 7
    rep = table.preservation_report(snap)
    assert rep["ok"] is True and rep["preserved"] == 7


# ---------------------------------------------------------------------------
# 6. 摘要按版本可回溯
# ---------------------------------------------------------------------------

def test_version_back_scenario_chain():
    r = mod.sum_version_back(1)
    c = r["canonical"]
    versions = c["versions"]
    assert [v["version"] for v in versions] == [1, 2, 3, 4, 5, 6]
    assert len({v["hash"] for v in versions}) == 6
    rb = c["rollback"]
    assert rb == {"new_version": 6, "target": 4}
    assert c["diff_v4_v6"]["changed_fields"] == []
    assert c["diff_v1_v5_fields"], "v1→v5 应有内容演进"
    assert c["chain_before"]["ok"] is True and c["chain_after"]["ok"] is True
    assert c["tamper_probe"]["ok"] is False
    assert len(c["tamper_probe"]["breaks"]) >= 1
    assert r["legacy"]["retrievable_versions"] == 0
    assert r["legacy"]["rollback_available"] is False
    assert mod.sum_version_back({"rollback_to": 2})["custom"]["ok"] is True


def test_store_hash_chain_and_rollback_direct():
    store = mod.SummaryStore()
    p = {"title": "t", "narrative": "n", "sections": {}, "conclusions": [],
         "constraints": [], "facts": [], "locks": [], "window_rounds": [],
         "window_ids": [], "round_range": [1, 1], "digest_boundary": "none"}
    v1 = store.add_version(author="auto", **p)
    v2 = store.add_version(author="auto", **p)
    v3 = store.add_version(author="user", **p)
    assert store.verify_chain()["ok"]
    rb = store.rollback(1)
    assert rb["version"] == 4 and rb["author"] == "rollback"
    assert rb["rollback_target"] == 1
    assert store.get("sum-v002")["version"] == 2
    d = store.diff(1, 4)
    assert d["ok"] and d["changed_fields"] == []


# ---------------------------------------------------------------------------
# 7. 生命周期：load / build / render / validate / metrics / audit / fallback /
#    determinism / replay
# ---------------------------------------------------------------------------

def test_load_canonical_and_file_and_missing(tmp_path):
    ld = mod.load_summary(1)
    assert ld["ok"] is True and ld["round_count"] == 80
    assert len(ld["config"]) == 12
    assert all(ld["config"][k] for k in
               ("keep_window_rounds", "sentence_boundary_only",
                "lock_preserve_user_edits", "generation_epoch_strict",
                "structured_constraints", "version_hash_chain"))
    p = tmp_path / "rounds.json"
    p.write_text(json.dumps({"rounds": [
        {"role": "user", "text": "文件里的第一轮：项目代号北斗，预算128万。"},
        {"role": "assistant", "text": "已记录。"}]}, ensure_ascii=False),
        encoding="utf-8")
    lf = mod.load_summary({"path": str(p)})
    assert lf["ok"] is True and lf["round_count"] == 2
    assert "北斗" in lf["rounds"][0]["text"]
    missing = mod.load_summary({"path": str(tmp_path / "nope.json")})
    assert missing["ok"] is False and "file_not_found" in missing["error"]


def test_build_canonical_pipeline():
    b = mod.build_summary(1)
    assert b["ok"] is True and b["pipeline_ok"] is True
    assert b["all_requirements_met"] is True
    s = b["summary"]
    assert s["requirements_met"] == 6 and s["requirements_total"] == 6
    assert (s["events"], s["transitions"], s["versions"]) == (24, 24, 9)
    assert (s["rounds"], s["constraints"]) == (80, 7)
    assert s["window_ids"] == [78, 79, 80] and len(s["hash"]) == 64
    assert all(e["fix_verified"] for e in b["scenario_evidence"].values())


def test_render_final_version_markers():
    rd = mod.render_summary(1)
    assert rd["ok"] is True and rd["version"] == 9
    assert rd["block_count"] == 6
    assert rd["window_round_count"] == 3
    assert rd["constraint_lines"] == 7
    assert rd["locked_conclusion_count"] == 1
    assert rd["all_markers"] is True
    assert mod.LOCK_DEADLINE_TEXT in rd["markdown"]
    assert mod.LOCK_DEADLINE_TEXT in rd["context"]
    assert "next_cursor" in rd["markdown"]
    assert rd["version_chain"][-1]["version"] == 9


def test_validate_canonical_and_bad_probes():
    v = mod.validate_summary(1)
    assert v["ok"] is True
    assert v["checks_passed"] == v["checks_total"] == 7
    assert v["bad_probe_count"] == 12
    assert v["bad_probes_rejected"] is True
    assert all(p["rejected"] for p in v["probes"])
    bad_cfg = mod.validate_summary({"max_chars": 0})
    assert bad_cfg["ok"] is False and bad_cfg["issues"]
    bad_win = mod.validate_summary({"keep_window": 0})
    assert bad_win["ok"] is False
    good_cfg = mod.validate_summary({"keep_window": 3, "max_chars": 600})
    assert good_cfg["ok"] is True


def test_metrics_locked_counters():
    m = mod.metrics_summary(1)
    c = m["counters"]
    assert (c["rounds_total"], c["window_rounds_kept"], c["compressed_rounds"],
            c["constraints_total"], c["constraints_preserved"],
            c["key_facts_registered"], c["versions_created"],
            c["user_lock_edits"], c["rollbacks"], c["locks_active"],
            c["compress_operations"], c["generations_started"],
            c["generations_applied"], c["stale_generations_rejected"],
            c["answers_served"]) == (
        80, 3, 77, 7, 7, 10, 9, 1, 1, 1, 6, 3, 1, 2, 2)
    assert c["hash_chain_verified"] is True
    assert c["sentence_cut_length_violations"] == 0
    assert c["lock_overwrites_by_auto"] == 0
    assert c["scenario_checks_passed"] == c["scenario_checks_total"] == 41
    assert m["all_requirements_met"] is True and m["requirements_met"] == 6


def test_audit_nine_stages_exact_order():
    a = mod.audit_summary(1)
    assert a["passed"] is True and a["stage_count"] == 9 and a["violations"] == []
    assert a["stages"] == [
        "load", "extract", "keep-window", "sentence-cut", "lock-edit",
        "gen-wait", "constraint-struct", "version-back", "canonical-replay"]
    assert [e["status"] for e in a["events"]] == ["ok"] * 9
    assert all(e["stage"] == s for e, s in zip(a["events"], a["stages"]))


def test_fallback_battery_and_error_state():
    fb = mod.fallback_summary(1)
    assert fb["all_safe"] is True
    assert fb["probes_ok"] == fb["probes_total"] == 20
    assert fb["raised_probes"] == [] and fb["structured_errors"] == []
    err = mod.fallback_summary({"error": "网络断了"})
    assert err["mode"] == "error-fallback"
    fs = err["fallback_state"]
    assert fs["user_can_retry"] is True
    assert fs["retry_button"] == "重试"
    assert fs["message"] == "网络断了"
    assert fs["blank_screen"] is False


def test_determinism_hash_stable_across_calls():
    d1 = mod.determinism_summary(1)
    d2 = mod.determinism_summary(1)
    assert d1["deterministic"] is True and d1["identical"] is True
    assert len(d1["hash"]) == 64
    assert d1["hashes"][0] == d1["hashes"][1] == d1["hashes"][2]
    assert d1["hash"] == d2["hash"]


def test_replay_canonical_script():
    rp = mod.replay_summary(1)
    assert rp["events"] == 24 and rp["transitions"] == 24
    assert rp["all_ok"] is True and rp["all_requirements_met"] is True
    assert all(t["ok"] for t in rp["transition_records"])
    assert rp["counters"] == {
        "versions": 9, "user_edits": 1, "rollbacks": 1,
        "generations_started": 3, "generations_applied": 1,
        "stale_rejected": 2, "answers": 2}
    assert rp["final"]["version"] == 9
    assert rp["final"]["window_ids"] == [78, 79, 80]
    assert len(rp["final"]["hash"]) == 64
    assert [c["id"] for c in rp["requirement_checks"]] == [
        "keep_window", "sentence_cut", "lock_edit", "gen_wait",
        "constraint_struct", "version_back"]
    assert all(c["met"] for c in rp["requirement_checks"])


def test_replay_custom_and_junk_scripts():
    custom = mod.replay_summary([
        {"op": "init"},
        {"op": "add_text", "text": "hello 自定义分页决定"},
        {"op": "compress", "through": 81},
    ])
    assert custom["events"] == 3 and custom["transitions"] == 3
    assert custom["all_ok"] is True
    assert custom["final"]["version"] == 1
    assert custom["final"]["window_ids"] == [79, 80, 81]

    via_dict = mod.replay_summary({"events": [{"op": "answer",
                                              "question": "上线日期"}]})
    assert via_dict["events"] == 1 and via_dict["transitions"] == 1

    junk = mod.replay_summary([{"type": "weird"}, "junk", None, 123])
    assert junk["events"] == 4 and junk["transitions"] == 4
    assert any(not t["ok"] for t in junk["transition_records"])
    assert junk["ok"] is True


# ---------------------------------------------------------------------------
# 8. CLI 子进程
# ---------------------------------------------------------------------------

def test_cli_check_and_audit_subprocess():
    cli = REPO / "ai" / "summary.py"
    for cmd, key in (("check", "all_fixes_verified"), ("audit", "all_fixes_verified"),
                     ("replay", "all_checks_met"), ("load", "round_count")):
        proc = subprocess.run([sys.executable, str(cli), cmd], cwd=REPO,
                              capture_output=True, text=True, timeout=60)
        assert proc.returncode == 0, (cmd, proc.stderr[-800:])
        payload = json.loads(proc.stdout)
        assert payload.get(key) in (True, 80), (cmd, payload.get(key))
