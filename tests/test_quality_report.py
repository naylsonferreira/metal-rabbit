import pytest

from scripts.quality_report import (
    COMMENT_MARKER,
    main,
    option_value,
    read_coverage_percent,
    read_duplication_stats,
    render_markdown,
)


@pytest.fixture
def coverage_xml(tmp_path):
    path = tmp_path / "coverage.xml"
    path.write_text(
        '<coverage line-rate="0.5" lines-valid="200" lines-covered="150"></coverage>',
        encoding="utf-8",
    )
    return path


@pytest.fixture
def duplication_report(tmp_path):
    path = tmp_path / "symilar.txt"
    path.write_text(
        "3 similar lines in 2 files\n==a.py:[1:4]\n==b.py:[1:4]\n"
        "TOTAL lines=1000 duplicates=25 percent=2.50\n",
        encoding="utf-8",
    )
    return path


def test_read_coverage_percent_when_line_counts_exist_then_uses_them(coverage_xml):
    assert read_coverage_percent(coverage_xml) == pytest.approx(75.0)


def test_read_coverage_percent_when_only_line_rate_then_falls_back_to_it(tmp_path):
    path = tmp_path / "coverage.xml"
    path.write_text('<coverage line-rate="0.9"></coverage>', encoding="utf-8")

    assert read_coverage_percent(path) == pytest.approx(90.0)


def test_read_duplication_stats_when_report_has_total_then_returns_counts_and_percent(
    duplication_report,
):
    lines, duplicates, percent = read_duplication_stats(duplication_report)

    assert lines == 1000
    assert duplicates == 25
    assert percent == pytest.approx(2.5)


def test_read_duplication_stats_when_total_line_is_missing_then_raises(tmp_path):
    path = tmp_path / "symilar.txt"
    path.write_text("nothing here\n", encoding="utf-8")

    with pytest.raises(ValueError, match="TOTAL"):
        read_duplication_stats(path)


def test_main_when_inputs_exist_then_writes_txt_report(
    tmp_path, coverage_xml, duplication_report, capsys
):
    output_txt = tmp_path / "out" / "quality.txt"

    exit_code = main(coverage_xml, duplication_report, output_txt, "demo")

    assert exit_code == 0
    assert output_txt.read_text(encoding="utf-8") == (
        "demo\nCoverage: 75.00%\nDuplication: 2.50%\n"
    )
    assert "coverage 75.00%" in capsys.readouterr().out


def test_main_when_markdown_out_provided_then_writes_comment_table(
    tmp_path, coverage_xml, duplication_report
):
    output_txt = tmp_path / "quality.txt"
    markdown_out = tmp_path / "pr-comment.md"

    exit_code = main(
        coverage_xml,
        duplication_report,
        output_txt,
        "demo",
        markdown_out=markdown_out,
    )

    assert exit_code == 0
    markdown = markdown_out.read_text(encoding="utf-8")
    assert COMMENT_MARKER in markdown
    assert "75.00%" in markdown
    assert "2.50%" in markdown
    assert "25 / 1000 linhas" in markdown


def test_render_markdown_when_called_then_has_marker_and_two_metric_rows():
    markdown = render_markdown(96.4, 1000, 24, 2.4)

    assert markdown.startswith(COMMENT_MARKER)
    assert "96.40%" in markdown
    assert "24 / 1000 linhas" in markdown


def test_main_when_coverage_xml_is_missing_then_exit_one_and_no_txt(
    tmp_path, duplication_report, capsys
):
    output_txt = tmp_path / "quality.txt"

    exit_code = main(tmp_path / "missing.xml", duplication_report, output_txt, "demo")

    assert exit_code == 1
    assert not output_txt.exists()
    assert "missing.xml" in capsys.readouterr().err


def test_option_value_when_flag_is_present_then_returns_the_next_argument():
    assert option_value(["--markdown-out", "out.md"], "--markdown-out") == "out.md"


def test_option_value_when_flag_is_absent_then_returns_none():
    assert option_value([], "--markdown-out") is None
