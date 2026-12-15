"""JSON and self-contained HTML report writer for Bronze/Silver/Gold GX validation."""

from __future__ import annotations

import html
import json
from dataclasses import asdict
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

from etl.quality.gates import ExpectationCheck, GateResult, Severity, TableGateResult

StageName = Literal["bronze", "silver", "gold"]
VALID_STAGES: tuple[StageName, ...] = ("bronze", "silver", "gold")
_STAGE_TITLES: dict[StageName, str] = {
    "bronze": "Bronze Quality Gate",
    "silver": "Silver Quality Gate",
    "gold": "Gold Quality Gate",
}
_VALID_SEVERITIES: tuple[Severity, ...] = ("critical", "warning")


def _validate_stage(stage: str) -> StageName:
    if not isinstance(stage, str) or stage not in VALID_STAGES:
        raise ValueError(f"Unsupported validation stage {stage!r}; expected one of {VALID_STAGES}")
    return stage  # type: ignore[return-value]


def _run_stage_path(out_dir: Path, run_id: str, stage: StageName) -> Path:
    if (
        not isinstance(run_id, str)
        or not run_id
        or "/" in run_id
        or "\\" in run_id
        or "\x00" in run_id
        or run_id in {".", ".."}
    ):
        raise ValueError(f"Invalid run_id {run_id!r}: must be a non-empty single path segment")
    runs_root = (out_dir / "runs").resolve()
    candidate = out_dir / "runs" / run_id / f"{stage}.json"
    try:
        candidate.resolve().relative_to(runs_root)
    except ValueError as exc:
        raise ValueError(f"Invalid run_id {run_id!r}: escapes runs directory") from exc
    return candidate


def _require_bool(value: Any, field_name: str) -> bool:
    if not isinstance(value, bool):
        raise TypeError(f"Expected bool for '{field_name}', got {type(value).__name__}")
    return value


def _require_int(value: Any, field_name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"Expected int for '{field_name}', got {type(value).__name__}")
    return value


def _require_str(value: Any, field_name: str) -> str:
    if not isinstance(value, str):
        raise TypeError(f"Expected str for '{field_name}', got {type(value).__name__}")
    return value


def _require_str_list(value: Any, field_name: str) -> list[str]:
    if not isinstance(value, list) or not all(isinstance(item, str) for item in value):
        raise TypeError(f"Expected list[str] for '{field_name}'")
    return list(value)


def gate_result_from_dict(data: dict[str, Any]) -> GateResult:
    """Deserialize a persisted stage gate dictionary back into a GateResult."""
    if not isinstance(data, dict):
        raise TypeError(f"Expected dict for gate result, got {type(data).__name__}")

    stage = _validate_stage(data["stage"])
    passed = _require_bool(data["passed"], "passed")
    tables_raw = data.get("tables", [])
    if not isinstance(tables_raw, list):
        raise TypeError("Expected list for 'tables'")

    tables: list[TableGateResult] = []
    for table_item in tables_raw:
        if not isinstance(table_item, dict):
            raise TypeError(f"Expected dict for table result, got {type(table_item).__name__}")
        checks_raw = table_item.get("checks", [])
        if not isinstance(checks_raw, list):
            raise TypeError("Expected list for 'checks'")

        checks: list[ExpectationCheck] = []
        for check_item in checks_raw:
            if not isinstance(check_item, dict):
                raise TypeError(f"Expected dict for check result, got {type(check_item).__name__}")
            column_raw = check_item.get("column")
            if column_raw is not None and not isinstance(column_raw, str):
                raise TypeError(f"Expected str or None for 'column', got {type(column_raw).__name__}")
            severity_raw = _require_str(check_item["severity"], "severity")
            if severity_raw not in _VALID_SEVERITIES:
                raise ValueError(f"Unsupported check severity {severity_raw!r}")
            severity: Severity = severity_raw  # type: ignore[assignment]
            checks.append(
                ExpectationCheck(
                    expectation_type=_require_str(check_item["expectation_type"], "expectation_type"),
                    column=column_raw,
                    success=_require_bool(check_item["success"], "success"),
                    severity=severity,
                    details=_require_str(check_item["details"], "details"),
                )
            )

        tables.append(
            TableGateResult(
                table_name=_require_str(table_item["table_name"], "table_name"),
                row_count=_require_int(table_item["row_count"], "row_count"),
                passed=_require_bool(table_item["passed"], "passed"),
                checks=checks,
            )
        )

    warnings = _require_str_list(data.get("warnings", []), "warnings")
    errors = _require_str_list(data.get("errors", []), "errors")
    return GateResult(
        stage=stage,
        passed=passed,
        tables=tables,
        warnings=warnings,
        errors=errors,
    )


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
    bronze_result: GateResult | None = None,
    silver_result: GateResult | None = None,
    gold_result: GateResult | None = None,
    quarantine_counts: dict[str, int] | None = None,
    transform_error: str | None = None,
    stages: tuple[StageName, ...] | None = None,
) -> str:
    quarantine_section = ""
    if quarantine_counts is not None:
        q_rows = (
            "".join(
                f"<tr><td><code>{html.escape(name)}</code></td><td>{int(count)}</td></tr>"
                for name, count in sorted(quarantine_counts.items())
            )
            or "<tr><td colspan='2' class='muted'>No quarantine tables reported</td></tr>"
        )
        quarantine_section = (
            "<section>"
            "<h2>Quarantine Row Counts</h2>"
            "<div class='card'>"
            "<table>"
            "<thead><tr><th>Quarantine Table</th><th>Row Count</th></tr></thead>"
            f"<tbody>{q_rows}</tbody>"
            "</table>"
            "</div>"
            "</section>"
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

    stage_results: dict[StageName, GateResult | None] = {
        "bronze": bronze_result,
        "silver": silver_result,
        "gold": gold_result,
    }
    if stages is None:
        stages = ("bronze", "silver", "gold") if gold_result is not None else ("bronze", "silver")

    stage_sections: list[str] = []
    for stage_name in stages:
        if stage_name == "silver" and transform_banner:
            stage_sections.append(transform_banner)
        stage_sections.append(_render_stage_section(stage_results[stage_name], _STAGE_TITLES[stage_name]))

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
  {quarantine_section}
  {"".join(stage_sections)}
</body>
</html>
"""


def save_stage_report(
    reports_dir: Path | str,
    *,
    stage: StageName,
    result: GateResult,
    run_at_utc: datetime,
    run_id: str | None = None,
    quarantine_counts: dict[str, int] | None = None,
) -> tuple[Path, Path]:
    """Write non-destructive per-stage latest_<stage>_report.{json,html} and optional run snapshot."""
    validated_stage = _validate_stage(stage)
    if result.stage != validated_stage:
        raise ValueError(
            f"GateResult stage {result.stage!r} does not match target stage {validated_stage!r}"
        )

    out_dir = Path(reports_dir)
    snapshot_path = _run_stage_path(out_dir, run_id, validated_stage) if run_id is not None else None
    out_dir.mkdir(parents=True, exist_ok=True)
    run_at = _utc_iso(run_at_utc)
    normalized_quarantine = (
        {str(k): int(v) for k, v in quarantine_counts.items()}
        if quarantine_counts is not None
        else None
    )

    stage_dict = asdict(result)
    payload: dict[str, Any] = {
        "run_at_utc": run_at.isoformat(),
        "stage": validated_stage,
        "overall_passed": result.passed,
        validated_stage: stage_dict,
        "quarantine_counts": normalized_quarantine or {},
    }
    if run_id is not None:
        payload["run_id"] = run_id

    latest_json_path = out_dir / f"latest_{validated_stage}_report.json"
    latest_html_path = out_dir / f"latest_{validated_stage}_report.html"
    latest_json_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")

    stage_kwargs: dict[str, GateResult | None] = {
        "bronze_result": result if validated_stage == "bronze" else None,
        "silver_result": result if validated_stage == "silver" else None,
        "gold_result": result if validated_stage == "gold" else None,
    }
    latest_html_path.write_text(
        _render_html(
            run_at=run_at,
            overall_passed=result.passed,
            quarantine_counts=normalized_quarantine,
            stages=(validated_stage,),
            **stage_kwargs,
        ),
        encoding="utf-8",
    )

    if snapshot_path is not None:
        snapshot_path.parent.mkdir(parents=True, exist_ok=True)
        snapshot_path.write_text(json.dumps(stage_dict, indent=2), encoding="utf-8")

    return latest_json_path, latest_html_path


def load_run_stage_result(
    reports_dir: Path | str,
    *,
    run_id: str,
    stage: StageName,
) -> GateResult | None:
    """Load a run-scoped stage GateResult from runs/<run_id>/<stage>.json, or None if missing/invalid."""
    validated_stage = _validate_stage(stage)
    snapshot_path = _run_stage_path(Path(reports_dir), run_id, validated_stage)
    if not snapshot_path.is_file():
        return None
    try:
        raw = json.loads(snapshot_path.read_text(encoding="utf-8"))
        gate = gate_result_from_dict(raw)
    except (OSError, UnicodeDecodeError, json.JSONDecodeError, KeyError, TypeError, ValueError):
        return None
    if gate.stage != validated_stage:
        return None
    return gate


def write_validation_report(
    reports_dir: Path | str,
    *,
    bronze_result: GateResult | None,
    silver_result: GateResult | None,
    quarantine_counts: dict[str, int],
    run_at_utc: datetime,
    transform_error: str | None = None,
    gold_result: GateResult | None = None,
    write_stage_reports: bool = True,
) -> tuple[Path, Path]:
    """Write timestamped JSON, latest_report.{json,html}, and optionally per-stage reports."""
    stage_entries: tuple[tuple[StageName, GateResult | None], ...] = (
        ("bronze", bronze_result),
        ("silver", silver_result),
        ("gold", gold_result),
    )
    for stage_name, stage_result in stage_entries:
        if stage_result is not None and stage_result.stage != stage_name:
            raise ValueError(
                f"GateResult stage {stage_result.stage!r} does not match target stage {stage_name!r}"
            )

    out_dir = Path(reports_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    run_at = _utc_iso(run_at_utc)

    results = [r for r in (bronze_result, silver_result, gold_result) if r is not None]
    overall_passed = (all(r.passed for r in results) if results else True) and not transform_error

    payload: dict[str, Any] = {
        "run_at_utc": run_at.isoformat(),
        "overall_passed": overall_passed,
        "bronze": asdict(bronze_result) if bronze_result is not None else None,
        "silver": asdict(silver_result) if silver_result is not None else None,
        "quarantine_counts": {str(k): int(v) for k, v in quarantine_counts.items()},
    }
    if gold_result is not None:
        payload["gold"] = asdict(gold_result)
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
            gold_result=gold_result,
            quarantine_counts=quarantine_counts,
            transform_error=transform_error,
        ),
        encoding="utf-8",
    )

    if write_stage_reports:
        for stage_name, stage_result in stage_entries:
            if stage_result is not None:
                save_stage_report(
                    out_dir,
                    stage=stage_name,
                    result=stage_result,
                    run_at_utc=run_at,
                    quarantine_counts=quarantine_counts if stage_name == "silver" else None,
                )

    return latest_json_path, latest_html_path
