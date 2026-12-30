"""Leak-free, stratified 24 Dev / 6 Holdout benchmark split builder by business_id."""

from __future__ import annotations

import hashlib
import json
import os
import random
import re
import zipfile
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

from evals.harness.contracts import EvalCase

_TIME_REL_RE = re.compile(
    r"hôm nay|hom nay|hôm qua|hom qua|tuần|tuan|tháng|thang|quý|quy|năm|nam|tết|tet", re.I
)


def _decode_zip_name(info: zipfile.ZipInfo) -> str:
    if not (info.flag_bits & 0x800):
        try:
            return info.filename.encode("cp437").decode("utf-8")
        except (UnicodeEncodeError, UnicodeDecodeError):
            pass
    return info.filename


def build_stratified_split(
    train_zip_path: Path,
    *,
    holdout_count: int = 6,
    seed: int = 42,
) -> dict[str, Any]:
    """Create a deterministic, leak-free Dev/Holdout split grouped strictly by business_id.

    Stratifies across file format archetype (xlsx, csv, sqlite/mixed) and question-volume tier
    (small 40-Q vs full 118-Q) so both splits cover all real-world data structures.
    """
    with zipfile.ZipFile(train_zip_path, "r") as zf:
        q_bytes = zf.read("train/questions.jsonl")
        a_bytes = zf.read("train/answers.jsonl")
        q_sha = hashlib.sha256(q_bytes).hexdigest()[:16]
        a_sha = hashlib.sha256(a_bytes).hexdigest()[:16]

        questions = [json.loads(l) for l in q_bytes.decode("utf-8").splitlines() if l.strip()]
        answers = {
            o["id"]: o
            for o in (json.loads(l) for l in a_bytes.decode("utf-8").splitlines() if l.strip())
        }

        biz_exts: dict[str, set[str]] = defaultdict(set)
        for info in zf.infolist():
            if info.is_dir():
                continue
            dec = _decode_zip_name(info)
            parts = dec.split("/")
            if len(parts) >= 4 and parts[1] == "data" and parts[3].lower() != "readme.md":
                ext = os.path.splitext(parts[3])[1].lower()
                if ext:
                    biz_exts[parts[2]].add(ext)

    biz_q_counts = Counter(q["business_id"] for q in questions)
    biz_unans = Counter(
        q["business_id"] for q in questions if answers[q["id"]]["type"] == "unanswerable"
    )

    # Assign stratum per business
    strata: dict[str, list[str]] = defaultdict(list)
    biz_meta: dict[str, dict[str, Any]] = {}
    for bid in sorted(biz_exts.keys()):
        exts = sorted(biz_exts[bid])
        if exts == [".xlsx"]:
            fmt = "xlsx"
        elif exts == [".csv"]:
            fmt = "csv"
        else:
            fmt = "sqlite_or_mixed"
        size_tier = "full" if biz_q_counts[bid] >= 80 else "small"
        stratum = f"{fmt}_{size_tier}"
        strata[stratum].append(bid)
        biz_meta[bid] = {
            "formats": exts,
            "stratum": stratum,
            "question_count": biz_q_counts[bid],
            "unanswerable_count": biz_unans[bid],
        }

    rng = random.Random(seed)
    holdout: list[str] = []

    # Guaranteed representation: 1 sqlite_or_mixed, 1 csv_full/small, remaining proportional from xlsx
    priority_strata = ["sqlite_or_mixed_full", "csv_full", "csv_small", "xlsx_small", "xlsx_full"]
    target_per_stratum = {
        "sqlite_or_mixed_full": 1,
        "csv_full": 1,
        "csv_small": 1,
        "xlsx_small": 1,
        "xlsx_full": 2,
    }
    for st in priority_strata:
        cands = list(strata.get(st, []))
        rng.shuffle(cands)
        # Prefer businesses with unanswerable cases when sampling holdout so safety metrics have signal
        cands.sort(key=lambda b: (biz_unans[b] > 0), reverse=True)
        take = min(target_per_stratum.get(st, 0), len(cands), holdout_count - len(holdout))
        holdout.extend(cands[:take])

    # Top up if any stratum was smaller than expected
    if len(holdout) < holdout_count:
        remaining = [b for b in sorted(biz_exts.keys()) if b not in holdout]
        rng.shuffle(remaining)
        holdout.extend(remaining[: holdout_count - len(holdout)])

    holdout = sorted(holdout)
    dev = sorted(b for b in biz_exts.keys() if b not in holdout)

    def _split_stats(bids: list[str]) -> dict[str, Any]:
        bset = set(bids)
        qs = [q for q in questions if q["business_id"] in bset]
        tcounts = Counter(answers[q["id"]]["type"] for q in qs)
        return {
            "business_count": len(bids),
            "question_count": len(qs),
            "answer_type_distribution": dict(tcounts.most_common()),
            "strata": dict(Counter(biz_meta[b]["stratum"] for b in bids)),
        }

    return {
        "split_version": "train_split_v1",
        "seed": seed,
        "source_questions_sha256_16": q_sha,
        "source_answers_sha256_16": a_sha,
        "leakage_policy": "Grouped strictly by business_id; holdout businesses are locked for regression evaluation only.",
        "dev_businesses": dev,
        "holdout_businesses": holdout,
        "dev_stats": _split_stats(dev),
        "holdout_stats": _split_stats(holdout),
        "business_metadata": biz_meta,
    }


def load_eval_cases_from_zip(
    train_zip_path: Path,
    business_ids: list[str] | set[str],
    *,
    limit: int | None = None,
    stratified: bool = False,
    min_unanswerable_ratio: float = 0.12,
    seed: int = 42,
) -> list[EvalCase]:
    """Load EvalCase records for a specific split (dev or holdout) with slice tags.

    When `stratified=True` and `limit` is set, balances coverage across ALL businesses in the split,
    all answer types (`number`, `percent`, `string`, `date`, `boolean`, `list`, `table`), and
    guarantees a healthy share of `unanswerable` cases so Missing-Data Recall & FAR are tested.
    """
    bset = set(business_ids)
    with zipfile.ZipFile(train_zip_path, "r") as zf:
        questions = [
            json.loads(l)
            for l in zf.read("train/questions.jsonl").decode("utf-8").splitlines()
            if l.strip()
        ]
        answers = {
            o["id"]: o
            for o in (
                json.loads(l)
                for l in zf.read("train/answers.jsonl").decode("utf-8").splitlines()
                if l.strip()
            )
        }

    all_cases: list[EvalCase] = []
    for q in questions:
        if q["business_id"] not in bset:
            continue
        ans = answers[q["id"]]
        atype = ans["type"]
        tags = [f"type:{atype}"]
        if bool(re.fullmatch(r"[\x00-\x7F]+", q["question"])):
            tags.append("no_diacritics")
        if _TIME_REL_RE.search(q["question"]):
            tags.append("time_relative")
        if atype == "unanswerable":
            tags.append("missing_data")

        all_cases.append(
            EvalCase(
                case_id=q["id"],
                workspace_id=q["business_id"],
                question=q["question"],
                as_of_date=q["as_of_date"],
                expected_status="missing_data" if atype == "unanswerable" else "answered",
                expected_type=None if atype == "unanswerable" else atype,
                expected_value=ans.get("answer"),
                aliases=ans.get("alias"),
                slice_tags=tags,
            )
        )
        if not stratified and limit is not None and len(all_cases) >= limit:
            break

    if not stratified or limit is None or len(all_cases) <= limit:
        return all_cases

    rng = random.Random(seed)
    unans_pool = [c for c in all_cases if c.expected_status == "missing_data"]
    ans_pool = [c for c in all_cases if c.expected_status != "missing_data"]

    # 1. Sample unanswerable cases spread across businesses
    target_unans = min(len(unans_pool), max(1, round(limit * min_unanswerable_ratio)))
    unans_by_biz: dict[str, list[EvalCase]] = defaultdict(list)
    for c in unans_pool:
        unans_by_biz[c.workspace_id].append(c)
    for lst in unans_by_biz.values():
        rng.shuffle(lst)
    selected: list[EvalCase] = []
    selected_ids: set[str] = set()
    biz_cycle = sorted(unans_by_biz.keys())
    rng.shuffle(biz_cycle)
    while len(selected) < target_unans and biz_cycle:
        next_cycle: list[str] = []
        for bid in biz_cycle:
            if len(selected) >= target_unans:
                break
            if unans_by_biz[bid]:
                c = unans_by_biz[bid].pop()
                selected.append(c)
                selected_ids.add(c.case_id)
                if unans_by_biz[bid]:
                    next_cycle.append(bid)
        biz_cycle = next_cycle

    # 2. Sample answerable cases round-robin across (expected_type, business_id)
    remaining_budget = limit - len(selected)
    by_type: dict[str, list[EvalCase]] = defaultdict(list)
    for c in ans_pool:
        by_type[c.expected_type or "other"].append(c)

    # Order each type bucket so businesses interleave evenly
    interleaved_by_type: dict[str, list[EvalCase]] = {}
    for tname, clist in sorted(by_type.items()):
        by_b: dict[str, list[EvalCase]] = defaultdict(list)
        for c in clist:
            by_b[c.workspace_id].append(c)
        for bl in by_b.values():
            rng.shuffle(bl)
        b_order = sorted(by_b.keys())
        rng.shuffle(b_order)
        flat: list[EvalCase] = []
        while b_order:
            nxt: list[str] = []
            for b in b_order:
                if by_b[b]:
                    flat.append(by_b[b].pop())
                    if by_b[b]:
                        nxt.append(b)
            b_order = nxt
        interleaved_by_type[tname] = flat

    # Guarantee every answer type gets fair representation, then fill proportionally
    biz_counts = Counter(c.workspace_id for c in selected)
    type_names = sorted(interleaved_by_type.keys())
    # Pass 1: up to min_per_type per type so rare types (boolean, date, list, table) are covered
    min_per_type = max(1, remaining_budget // (len(type_names) * 2)) if type_names else 0
    for _ in range(min_per_type):
        for tname in type_names:
            if len(selected) >= limit:
                break
            bucket = interleaved_by_type[tname]
            if bucket:
                # Pick candidate from least-represented business in top window
                best_i = min(range(min(len(bucket), 12)), key=lambda i: biz_counts[bucket[i].workspace_id])
                c = bucket.pop(best_i)
                selected.append(c)
                selected_ids.add(c.case_id)
                biz_counts[c.workspace_id] += 1

    # Pass 2: fill remaining slots proportionally across all remaining answerable cases, balancing businesses
    leftover = [c for lst in interleaved_by_type.values() for c in lst if c.case_id not in selected_ids]
    rng.shuffle(leftover)
    leftover_by_biz: dict[str, list[EvalCase]] = defaultdict(list)
    for c in leftover:
        leftover_by_biz[c.workspace_id].append(c)
    while len(selected) < limit and leftover_by_biz:
        # Always pick from currently least-represented business
        bid = min(leftover_by_biz.keys(), key=lambda b: (biz_counts[b], b))
        c = leftover_by_biz[bid].pop()
        selected.append(c)
        selected_ids.add(c.case_id)
        biz_counts[bid] += 1
        if not leftover_by_biz[bid]:
            del leftover_by_biz[bid]

    selected.sort(key=lambda c: (c.workspace_id, c.case_id))
    return selected
