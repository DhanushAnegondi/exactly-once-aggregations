import json

import pytest

from dqkit.runner import Result, exit_code, load_checks, render, summarize


def test_load_checks_returns_sql_files_by_stem_in_name_order(tmp_path):
    (tmp_path / "b.sql").write_text("select 2")
    (tmp_path / "a.sql").write_text("select 1")
    (tmp_path / "notes.txt").write_text("ignored")
    assert list(load_checks(tmp_path).items()) == [("a", "select 1"), ("b", "select 2")]


def test_load_checks_refuses_a_directory_with_no_checks(tmp_path):
    with pytest.raises(ValueError, match="no .sql checks"):
        load_checks(tmp_path)


def test_summarize_counts_every_row_and_keeps_the_first_five_as_dicts():
    rows = [("r", n) for n in range(7)]
    result = summarize("c", ["rule_id", "n"], rows)
    assert result.violations == 7
    assert result.samples == [{"rule_id": "r", "n": n} for n in range(5)]


def test_summarize_of_no_rows_is_a_pass():
    assert summarize("c", ["rule_id"], []) == Result("c", 0, [])


def test_render_prints_name_and_count_then_each_sample_as_json():
    out = render([Result("a", 0, []), Result("b", 2, [{"k": 1}, {"k": 2}])])
    assert out.splitlines() == ["a 0", "b 2", '  {"k": 1}', '  {"k": 2}']
    assert json.loads(out.splitlines()[2]) == {"k": 1}


def test_exit_code_is_1_on_any_violation_else_0():
    assert exit_code([Result("a", 0, []), Result("b", 1, [{}])]) == 1
    assert exit_code([Result("a", 0, []), Result("b", 0, [])]) == 0
