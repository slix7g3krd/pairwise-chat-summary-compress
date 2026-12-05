import pytest
import ai.summary as mod

CASES = [
    ("sum_keep_window", (1,)),
    ("sum_sentence_cut", (1,)),
    ("sum_lock_edit", (1,)),
    ("sum_gen_wait", (1,)),
    ("sum_constraint_struct", (1,)),
    ("sum_version_back", (1,)),
    ("load_summary", (1,)),
    ("build_summary", (1,)),
    ("render_summary", (1,)),
    ("validate_summary", (1,)),
    ("metrics_summary", (1,)),
    ("audit_summary", (1,)),
    ("fallback_summary", (1,)),
    ("determinism_summary", (1,)),
    ("replay_summary", (1,)),
]

@pytest.mark.parametrize("fn_name,args", CASES)
def test_contract(fn_name, args):
    fn = getattr(mod, fn_name)
    assert fn(*args) is not None
