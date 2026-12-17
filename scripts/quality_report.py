import re
import sys
import xml.etree.ElementTree as ElementTree
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
COVERAGE_XML = REPO_ROOT / "coverage.xml"
DUPLICATION_REPORT = REPO_ROOT / ".quality" / "symilar.txt"
TOTAL_PATTERN = re.compile(r"^TOTAL lines=(\d+) duplicates=(\d+) percent=([\d.]+)$", re.MULTILINE)
OUTPUT_TXT = REPO_ROOT / ".quality" / "quality.txt"
COMMENT_MARKER = "<!-- quality-report -->"


def read_coverage_percent(coverage_xml):
    root = ElementTree.parse(coverage_xml).getroot()
    valid = int(root.attrib.get("lines-valid", 0))
    if valid:
        return int(root.attrib["lines-covered"]) * 100 / valid
    return float(root.attrib["line-rate"]) * 100


def read_duplication_stats(duplication_report):
    text = Path(duplication_report).read_text(encoding="utf-8")
    match = TOTAL_PATTERN.search(text)
    if match is None:
        raise ValueError(f"TOTAL line missing in {Path(duplication_report).name}")
    return int(match.group(1)), int(match.group(2)), float(match.group(3))


def render_txt(coverage_percent, duplication_percent, title):
    return (
        f"{title}\n"
        f"Coverage: {coverage_percent:.2f}%\n"
        f"Duplication: {duplication_percent:.2f}%\n"
    )


def render_markdown(
    coverage_percent,
    duplication_lines,
    duplication_duplicates,
    duplication_percent,
):
    rows = [
        COMMENT_MARKER,
        "### Quality (CI)",
        "",
        "| Metric | Value |",
        "| --- | --- |",
        f"| Coverage (`src`) | **{coverage_percent:.2f}%** |",
        (
            f"| Duplicated code (`symilar`) | **{duplication_percent:.2f}%** "
            f"({duplication_duplicates} / {duplication_lines} lines) |"
        ),
    ]
    return "\n".join(rows) + "\n"


def option_value(arguments, flag):
    if flag not in arguments:
        return None
    return arguments[arguments.index(flag) + 1]


def main(
    coverage_xml=COVERAGE_XML,
    duplication_report=DUPLICATION_REPORT,
    output_txt=OUTPUT_TXT,
    title=REPO_ROOT.name,
    markdown_out=None,
):
    missing = [path for path in (coverage_xml, duplication_report) if not Path(path).exists()]
    if missing:
        names = ", ".join(Path(path).name for path in missing)
        print(f"Missing input for the report: {names}. Run 'make coverage-gate' and 'make duplication'.", file=sys.stderr)
        return 1

    coverage_percent = read_coverage_percent(coverage_xml)
    total_lines, duplicate_lines, duplication_percent = read_duplication_stats(duplication_report)

    output_path = Path(output_txt)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(
        render_txt(coverage_percent, duplication_percent, title), encoding="utf-8"
    )

    if markdown_out is not None:
        markdown_path = Path(markdown_out)
        markdown_path.parent.mkdir(parents=True, exist_ok=True)
        markdown_path.write_text(
            render_markdown(
                coverage_percent,
                total_lines,
                duplicate_lines,
                duplication_percent,
            ),
            encoding="utf-8",
        )

    print(
        f"{output_path.name}: coverage {coverage_percent:.2f}% | "
        f"duplication {duplication_percent:.2f}%"
    )
    return 0


def cli(arguments):
    return main(markdown_out=option_value(arguments, "--markdown-out"))


if __name__ == "__main__":
    sys.exit(cli(sys.argv[1:]))
