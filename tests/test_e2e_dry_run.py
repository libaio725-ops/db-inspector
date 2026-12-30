"""End-to-end CLI tests running inspect_run.py with --dry-run --mock."""

from __future__ import annotations

from pathlib import Path

from inspect_run import run


def test_e2e_dry_run_mock_html_escape_and_heartbeat(tmp_path: Path, capsys):
    out_dir = tmp_path / "reports"
    hb_file = tmp_path / "db_inspector.prom"

    rc = run(
        [
            "--dry-run",
            "--mock",
            "--output-dir",
            str(out_dir),
            "--heartbeat-file",
            str(hb_file),
        ]
    )
    assert rc == 0

    stdout = capsys.readouterr().out
    assert "pay-mysql-02-r1" in stdout
    assert "order-mysql-01-m" in stdout
    assert "crm-mysql-04-m" in stdout
    assert "PMM QAN" in stdout
    assert "user-mysql-03-m" in stdout
    assert "sync_binlog" in stdout
    assert "wms-mysql-05-r1" in stdout
    assert "10.10.8.99:9104" in stdout

    html_files = list(out_dir.rglob("*.html"))
    assert len(html_files) == 1
    html_content = html_files[0].read_text(encoding="utf-8")
    # Verify Jinja2 HTML escaping of SQL comparison operators
    assert "created_at &lt; &#39;2026-01-01&#39; AND amount &gt; 0" in html_content

    hb_content = hb_file.read_text(encoding="utf-8")
    assert 'db_inspector_last_success_timestamp{engine="mysql"}' in hb_content
    assert 'db_inspector_last_p0_count{engine="mysql"} 1' in hb_content


def test_e2e_filtered_biz_skip_direct(tmp_path: Path, capsys):
    out_dir = tmp_path / "reports"
    rc = run(
        [
            "--dry-run",
            "--mock",
            "--biz",
            "order",
            "--skip-direct",
            "--output-dir",
            str(out_dir),
        ]
    )
    assert rc == 0
    stdout = capsys.readouterr().out
    assert "纳管 `2`" in stdout
    assert "10.10.8.99:9104" not in stdout
