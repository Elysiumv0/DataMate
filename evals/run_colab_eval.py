"""Colab / Self-Hosted GPU Evaluation Runner for DataMateAgent (Qwen3.5-9B / Qwen4-35B-A3B via vLLM).

Example usage on Google Colab after starting vLLM:
    vllm serve Qwen/Qwen3.5-9B --quantization bitsandbytes --max-model-len 32768 --enable-prefix-caching --port 8000

    python evals/run_colab_eval.py \
        --train-zip /content/train.zip \
        --split-manifest evals/splits/train_split_v1.json \
        --split dev \
        --base-url http://127.0.0.1:8000/v1 \
        --model Qwen/Qwen3.5-9B \
        --limit 50 \
        --repeats-k 1 \
        --output-dir runs/qwen35_9b_dev50
"""

from __future__ import annotations

import argparse
import json
import os
import tempfile
import zipfile
from pathlib import Path

from datamate.agent.orchestrator.fsm import AgentConfig, DataMateAgent
from datamate.infra.llm.client import OpenAICompatibleModelClient
from datamate.infra.memory.store import AgentMemoryStore
from datamate.agent.tools.time_resolver import SolarLunarCalendar
from datamate.core.config import DataMateConfig, ModelConfig
from datamate.ingestion.pipeline import IngestPipeline
from evals.harness.contracts import EvalCase
from evals.harness.runner import render_scorecard_markdown, run_evaluation
from evals.harness.split import load_eval_cases_from_zip
from datamate.infra.observability.logging import configure_logging


def _decode_zip_name(info: zipfile.ZipInfo) -> str:
    if not (info.flag_bits & 0x800):
        try:
            return info.filename.encode("cp437").decode("utf-8")
        except (UnicodeEncodeError, UnicodeDecodeError):
            pass
    return info.filename


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run DataMate Production Evaluation against self-hosted vLLM.")
    parser.add_argument("--train-zip", required=True, type=Path, help="Path to train.zip")
    parser.add_argument("--split-manifest", default=Path("evals/splits/train_split_v1.json"), type=Path)
    parser.add_argument("--split", choices=["dev", "holdout"], default="dev")
    parser.add_argument("--base-url", default="http://127.0.0.1:8000/v1")
    parser.add_argument("--model", default="Qwen/Qwen3.5-9B")
    parser.add_argument("--api-key", default="local-self-hosted")
    parser.add_argument("--api-key-env", default=None, help="Read API key from this environment variable instead of --api-key.")
    parser.add_argument("--disable-query-cache", action="store_true", help="Required for independent repeated evaluation runs.")
    parser.add_argument("--prepare-only", action="store_true", help="Ingest required workspaces and exit before any LLM call.")
    parser.add_argument("--always-thinking", action="store_true", help="Enable reasoning on every LLM turn for ablation studies.")
    parser.add_argument("--full-business-rules", action="store_true", help="Disable the 2200-character business-rule truncation.")
    parser.add_argument("--case-ids", default=None, help="Optional comma-separated case IDs inside the loaded --limit set.")
    parser.add_argument("--stratified", action="store_true", help="Stratify sampled cases across all businesses, answer types, and unanswerable cases.")
    parser.add_argument("--seed", type=int, default=42, help="Random seed for stratified sampling.")
    parser.add_argument("--limit", type=int, default=50, help="Max eval cases (set 0 for full split)")
    parser.add_argument("--repeats-k", type=int, default=1, help="Repeats per case for pass@k / pass^k")
    parser.add_argument("--resume", action="store_true", help="Resume from existing predictions.jsonl in --output-dir (skip completed cases, retry technical_error).")
    parser.add_argument("--min-delay-seconds", type=float, default=0.0, help="Optional pacing delay between executed cases to avoid API 429 rate limits.")
    parser.add_argument("--data-root", default=Path(".datamate_eval"), type=Path)
    parser.add_argument("--memory-db", default=None, type=Path, help="Optional SQLite store containing workspace semantic contracts.")
    parser.add_argument("--output-dir", default=Path("runs/eval_latest"), type=Path)
    args = parser.parse_args(argv)
    if args.api_key_env:
        if args.api_key_env not in os.environ:
            parser.error(f"Environment variable is not set: {args.api_key_env}")
        args.api_key = os.environ[args.api_key_env]

    configure_logging(json_output=True, level="WARNING")
    manifest_split = json.loads(args.split_manifest.read_text(encoding="utf-8"))
    biz_ids = manifest_split["dev_businesses"] if args.split == "dev" else manifest_split["holdout_businesses"]
    cases = load_eval_cases_from_zip(
        args.train_zip,
        biz_ids,
        limit=(None if args.limit <= 0 else args.limit),
        stratified=args.stratified,
        seed=args.seed,
    )
    if args.case_ids:
        requested_ids = [cid.strip() for cid in args.case_ids.split(",") if cid.strip()]
        cases_by_id = {c.case_id: c for c in cases}
        missing_ids = [cid for cid in requested_ids if cid not in cases_by_id]
        if missing_ids:
            parser.error(f"Case IDs not found inside loaded --limit set: {missing_ids}")
        cases = [cases_by_id[cid] for cid in requested_ids]
    needed_biz = sorted({c.workspace_id for c in cases})
    print(f"Loaded {len(cases)} eval cases across {len(needed_biz)} businesses ({args.split} split).")

    cfg = DataMateConfig(
        data_root=args.data_root,
        model=ModelConfig(base_url=args.base_url, model_name=args.model, api_key=args.api_key),
    )
    ingest = IngestPipeline(config=cfg)

    # Extract calendar, rulebook, and ingest needed businesses into Gold DuckDB (idempotent!)
    biz_contexts: dict[str, dict[str, object]] = {}
    with tempfile.TemporaryDirectory(prefix="dm_colab_stage_") as td:
        td_path = Path(td)
        with zipfile.ZipFile(args.train_zip, "r") as zf:
            cal_path = td_path / "calendar.csv"
            cal_path.write_bytes(zf.read("train/calendar.csv"))
            calendar = SolarLunarCalendar.from_csv(cal_path)
            rulebook_text = zf.read("train/rulebook.md").decode("utf-8", errors="replace")

            for bid in needed_biz:
                bdir = td_path / bid
                bdir.mkdir(parents=True, exist_ok=True)
                readme_txt = ""
                for info in zf.infolist():
                    if info.is_dir():
                        continue
                    dec = _decode_zip_name(info)
                    parts = dec.split("/")
                    if len(parts) >= 4 and parts[1] == "data" and parts[2] == bid:
                        fname = Path(parts[3]).name
                        raw = zf.read(info.filename)
                        (bdir / fname).write_bytes(raw)
                        if fname.lower() == "readme.md":
                            readme_txt = raw.decode("utf-8", errors="replace")

                snap_manifest, _ = ingest.ingest_directory(workspace_id=bid, directory=bdir)
                gold_path = ingest.object_store.resolve_path(snap_manifest.gold_duckdb_key)
                sem_yaml = ingest.object_store.get_bytes(snap_manifest.semantic_model_key).decode("utf-8")
                sem_json = json.loads(
                    ingest.object_store.get_bytes(
                        snap_manifest.semantic_model_key.replace(".yaml", ".json")
                    ).decode("utf-8")
                )
                biz_contexts[bid] = {
                    "snapshot_id": snap_manifest.snapshot_id,
                    "schema_hash": snap_manifest.schema_hash,
                    "gold_path": gold_path,
                    "sem_yaml": sem_yaml,
                    "date_min": sem_json.get("workspace_date_min"),
                    "date_max": sem_json.get("workspace_date_max"),
                    "readme": readme_txt,
                }
                print(f"  [Gold Ready] {bid}: {snap_manifest.snapshot_id} (reused={snap_manifest.reused_from_idempotency})")

    if args.prepare_only:
        print(f"Prepared {len(biz_contexts)} workspaces; no LLM calls made.")
        return 0

    model_client = OpenAICompatibleModelClient(cfg.model)
    memory_store = AgentMemoryStore(args.memory_db) if args.memory_db else None
    agent = DataMateAgent(
        model_client=model_client,
        memory_store=memory_store,
        config=AgentConfig(
            enable_query_cache=not args.disable_query_cache,
            force_thinking=args.always_thinking,
            business_rules_max_chars=None if args.full_business_rules else 2200,
        ),
        calendar=calendar,
    )

    def _run_case(case: EvalCase):
        ctx = biz_contexts[case.workspace_id]
        print(f"[CASE START] {case.case_id} ({case.workspace_id})", flush=True)
        resp, trace = agent.answer_question(
            workspace_id=case.workspace_id,
            snapshot_id=str(ctx["snapshot_id"]),
            question_id=case.case_id,
            question=case.question,
            as_of_date=case.as_of_date,
            gold_duckdb_path=ctx["gold_path"],  # type: ignore[arg-type]
            semantic_model_yaml=str(ctx["sem_yaml"]),
            workspace_date_min=ctx["date_min"],  # type: ignore[arg-type]
            workspace_date_max=ctx["date_max"],  # type: ignore[arg-type]
            business_rules_text=rulebook_text,
            readme_text=str(ctx["readme"]),
            schema_hash=str(ctx["schema_hash"]),
        )
        predicted = resp.answer.value if resp.answer else None
        predicted_log = json.dumps(predicted, ensure_ascii=True)
        print(
            f"[CASE DONE] {case.case_id} status={resp.status.value} value={predicted_log} "
            f"calls={trace.llm_calls} latency_s={trace.total_duration_ms / 1000:.1f}",
            flush=True,
        )
        return resp, trace

    args.output_dir.mkdir(parents=True, exist_ok=True)
    scorecard, _ = run_evaluation(
        eval_name=(
            f"{args.model.split('/')[-1]}_{args.split}"
            f"{'_always_think' if args.always_thinking else '_adaptive'}"
            f"{'_full_rules' if args.full_business_rules else '_compact_rules'}"
        ),
        split_name=args.split,
        cases=cases,
        agent_fn=_run_case,
        repeats_k=args.repeats_k,
        trace_jsonl_path=args.output_dir / "traces.jsonl",
        scorecard_json_path=args.output_dir / "scorecard.json",
        failures_jsonl_path=args.output_dir / "failures.jsonl",
        predictions_jsonl_path=args.output_dir / "predictions.jsonl",
        resume=args.resume,
        min_delay_seconds=args.min_delay_seconds,
    )
    md = render_scorecard_markdown(scorecard)
    (args.output_dir / "scorecard.md").write_text(md, encoding="utf-8")
    print("\n" + md)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
