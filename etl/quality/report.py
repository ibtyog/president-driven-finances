"""JSON and self-contained HTML report writer for Bronze/Silver GX validation."""

from __future__ import annotations

import html
import json
from dataclasses import asdict
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from etl.quality.gates import GateResult


def _utc_iso(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def _badge(passed: bool, *, label_pass: str = "PASS", label_fail: str = "FAIL") -> str:
    cls = "badge-pass" if passed else "badge-fail"
    text = label_pass if passed else label_fail
    return f'<span class="badge {cls}">{html.escape(text)}</span>'


def _render_stage_section(result: GateResult | None, title: str) -> str:
    if result is None:
        return f"<section><h2>{html.escape(title)}</h2><p class='muted'>Not executed in this run.</p></section>"

    rows_html: list[str] = []
    for table in result.tables:
        total = len(table.checks)
        passed_count = sum(1 for c in table.checks if c.success)
        failed_crit = sum(1 for c in table.checks if not c.success and c.severity == "critical")
        warn_count = sum(1 for c in table.checks if not c.success and c.severity == "warning")
        check_items = "".join(
            "<tr>"
            f"<td><code>{html.escape(c.expectation_type)}</code></td>"
            f"<td><code>{html.escape(c.column or '-')}</code></td>"
            f"<td>{html.escape(c.severity)}</td>"
            f"<td>{_badge(c.success, label_pass='OK', label_fail='FAIL' if c.severity == 'critical' else 'WARN')}</td>"
            f"<td>{html.escape(c.details)}</td>"
            "</tr>"
            for c in table.checks
        )
        rows_html.append(
            "<div class='card'>"
            f"<div class='card-head'><strong>{html.escape(table.table_name)}</strong>"
            f"<span>Rows: {table.row_count} | Checks: {passed_count}/{total} passed"
            f" | Critical fails: {failed_crit} | Warnings: {warn_count} {_badge(table.passed)}</span></div>"
            "<table><thead><tr><th>Expectation</th><th>Column</th><th>Severity</th><th>Status</th><th>Details</th></tr></thead>"
            f"<tbody>{check_items}</tbody></table>"
            "</div>"
        )

    warnings_html = (
        "<ul>" + "".join(f"<li>{html.escape(w)}</li>" for w in result.warnings) + "</ul>"
        if result.warnings
        else "<p class='muted'>None</p>"
    )
    errors_html = (
        "<ul>" + "".join(f"<li>{html.escape(e)}</li>" for e in result.errors) + "</ul>"
        if result.errors
        else "<p class='muted'>None</p>"
    )
    return (
        f"<section><h2>{html.escape(title)} {_badge(result.passed)}</h2>"
        + "".join(rows_html)
        + f"<h3>Warnings ({len(result.warnings)})</h3>{warnings_html}"
        + f"<h3>Errors ({len(result.errors)})</h3>{errors_html}"
        + "</section>"
    )


def _render_html(
    *,
    run_at: datetime,
    overall_passed: bool,
    bronze_result: GateResult | None,
    silver_result: GateResult | None,
    quarantine_counts: dict[str, int],
    transform_error: str | None = None,
) -> str:
    q_rows = (
        "".join(
            f"<tr><td><code>{html.escape(name)}</code></td><td>{int(count)}</td></tr>"
            for name, count in sorted(quarantine_counts.items())
        )
        or "<tr><td colspan='2' class='muted'>No quarantine tables reported</td></tr>"
    )
    transform_banner = (
        "<section>"
        f"<h2>Silver Transform {_badge(False)}</h2>"
        "<div class='card'>"
        f"<div class='card-head'><strong>dbt Transform Failure</strong>{_badge(False)}</div>"
        f"<p style='padding: 0.75rem 1rem; margin: 0;'><code>{html.escape(transform_error)}</code></p>"
        "</div>"
        "</section>"
        if transform_error
        else ""
    )
    return f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>PDF Data Quality Report</title>
  <style>
    body {{ font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; margin: 2rem auto; max-width: 1100px; padding: 0 1rem; color: #1f2937; background: #f9fafb; }}
    header {{ display: flex; justify-content: space-between; align-items: center; border-bottom: 2px solid #e5e7eb; padding-bottom: 1rem; margin-bottom: 1.5rem; }}
    h1 {{ margin: 0; font-size: 1.5rem; }}
    h2 {{ margin-top: 1.75rem; font-size: 1.2rem; display: flex; align-items: center; gap: 0.5rem; }}
    h3 {{ margin-top: 1rem; font-size: 1rem; }}
    .muted {{ color: #6b7280; }}
    .badge {{ display: inline-block; padding: 0.15rem 0.55rem; border-radius: 9999px; font-size: 0.78rem; font-weight: 600; }}
    .badge-pass {{ background: #d1fae5; color: #065f46; }}
    .badge-fail {{ background: #fee2e2; color: #991b1b; }}
    .card {{ background: #ffffff; border: 1px solid #e5e7eb; border-radius: 0.5rem; margin-bottom: 1rem; overflow: hidden; }}
    .card-head {{ display: flex; justify-content: space-between; align-items: center; padding: 0.75rem 1rem; background: #f3f4f6; border-bottom: 1px solid #e5e7eb; font-size: 0.92rem; }}
    table {{ width: 100%; border-collapse: collapse; font-size: 0.85rem; background: #ffffff; }}
    th, td {{ text-align: left; padding: 0.5rem 0.75rem; border-bottom: 1px solid #f3f4f6; vertical-align: top; }}
    th {{ background: #fafafa; color: #4b5563; font-weight: 600; }}
    code {{ font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; font-size: 0.82rem; }}
  </style>
</head>
<body>
  <header>
    <div>
      <h1>PDF Silver ETL — Great Expectations Report</h1>
      <div class="muted">Run at (UTC): {html.escape(run_at.isoformat())}</div>
    </div>
    <div>Overall: {_badge(overall_passed)}</div>
  </header>
  <section>
    <h2>Quarantine Row Counts</h2>
    <div class="card">
      <table>
        <thead><tr><th>Quarantine Table</th><th>Row Count</th></tr></thead>
        <tbody>{q_rows}</tbody>
      </table>
    </div>
  </section>
  {_render_stage_section(bronze_result, "Bronze Quality Gate")}
  {transform_banner}
  {_render_stage_section(silver_result, "Silver Quality Gate")}
</body>
</html>
"""


def write_validation_report(
    reports_dir: Path | str,
    *,
    bronze_result: GateResult | None,
    silver_result: GateResult | None,
    quarantine_counts: dict[str, int],
    run_at_utc: datetime,
    transform_error: str | None = None,
) -> tuple[Path, Path]:
    """Write timestamped JSON, latest_report.json, and latest_report.html."""
    out_dir = Path(reports_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    run_at = _utc_iso(run_at_utc)

    results = [r for r in (bronze_result, silver_result) if r is not None]
    overall_passed = (all(r.passed for r in results) if results else True) and not transform_error

    payload: dict[str, Any] = {
        "run_at_utc": run_at.isoformat(),
        "overall_passed": overall_passed,
        "bronze": asdict(bronze_result) if bronze_result is not None else None,
        "silver": asdict(silver_result) if silver_result is not None else None,
        "quarantine_counts": {str(k): int(v) for k, v in quarantine_counts.items()},
    }
    if transform_error:
        payload["transform_error"] = transform_error

    serialized = json.dumps(payload, indent=2)
    timestamped_path = out_dir / f"report_{run_at.strftime('%Y%m%dT%H%M%SZ')}.json"
    latest_json_path = out_dir / "latest_report.json"
    latest_html_path = out_dir / "latest_report.html"

    timestamped_path.write_text(serialized, encoding="utf-8")
    latest_json_path.write_text(serialized, encoding="utf-8")
    latest_html_path.write_text(
        _render_html(
            run_at=run_at,
            overall_passed=overall_passed,
            bronze_result=bronze_result,
            silver_result=silver_result,
            quarantine_counts=quarantine_counts,
            transform_error=transform_error,
        ),
        encoding="utf-8",
    )
    return latest_json_path, latest_html_path
