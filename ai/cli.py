"""CLI: ``ai classify`` and ``ai compare``."""

from __future__ import annotations

import argparse
import logging
from collections import Counter
from collections.abc import Sequence

import pyarrow.parquet as pq

from ai.config import AISettings
from ai.runner import predictions_path, run_classification

logger = logging.getLogger(__name__)

_LOG_FORMAT = "%(asctime)s %(levelname)s [%(name)s] %(message)s"


def _configure_logging() -> None:
    pkg_logger = logging.getLogger("ai")
    for handler in list(pkg_logger.handlers):
        pkg_logger.removeHandler(handler)
        handler.close()
    pkg_logger.setLevel(logging.INFO)
    pkg_logger.propagate = True
    stream_handler = logging.StreamHandler()
    stream_handler.setFormatter(logging.Formatter(_LOG_FORMAT))
    pkg_logger.addHandler(stream_handler)


def _read(settings: AISettings, version: str) -> dict[str, dict]:
    path = predictions_path(settings, version)
    if not path.is_file():
        raise FileNotFoundError(f"predictions.parquet not found for {version}: {path}")
    return {r["truth_post_id"]: r for r in pq.read_table(path).to_pylist()}


def _compare(settings: AISettings, v1: str, v2: str) -> None:
    a, b = _read(settings, v1), _read(settings, v2)
    shared = sorted(a.keys() & b.keys())
    logger.info("%s vs %s: %d shared posts", v1, v2, len(shared))
    if not shared:
        return
    for task in ("topic", "sentiment"):
        same = sum(a[i][f"{task}_pred"] == b[i][f"{task}_pred"] for i in shared)
        logger.info("%s agreement: %.1f%%", task, 100 * same / len(shared))
        for version, rows in ((v1, a), (v2, b)):
            counts = Counter(rows[i][f"{task}_pred"] for i in shared)
            logger.info(
                "%s %s labels: %s",
                version,
                task,
                ", ".join(f"{k}={n}" for k, n in sorted(counts.items())),
            )


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="ai", description="Classify Truth Social posts with Laya."
    )
    sub = parser.add_subparsers(dest="command", required=True)
    classify = sub.add_parser("classify", help="Classify posts that have no prediction yet")
    classify.add_argument("--model", help="Model version (default: AI_MODEL_VERSION)")
    classify.add_argument(
        "--first-in-slot-only",
        action="store_true",
        help="Only classify posts that are the first in their slot",
    )
    compare = sub.add_parser("compare", help="Compare predictions of two model versions")
    compare.add_argument("version_a")
    compare.add_argument("version_b")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint."""
    args = _build_parser().parse_args(argv)
    _configure_logging()
    try:
        settings = AISettings()
        if args.command == "classify":
            result = run_classification(
                settings, model_version=args.model, first_in_slot_only=args.first_in_slot_only
            )
            logger.info(
                "Classified %d new posts (%d total) -> %s", result.new, result.total, result.path
            )
        else:
            _compare(settings, args.version_a, args.version_b)
    except (ValueError, FileNotFoundError, ImportError) as exc:
        logger.error("%s", exc)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
