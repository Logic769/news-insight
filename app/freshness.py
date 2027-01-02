"""WP3 freshness report: published/discovered → commit → ingest → stage → available.

Report only reads SQLite (never writes) and emits no article titles, bodies,
URLs, prompts or secrets. Nightly/maintenance windows are opt-in CLI parameters;
the raw and adjusted views are both reported.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import math
import sqlite3
import sys
from pathlib import Path
from typing import Any
from urllib.parse import quote
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from app import analysis_contract
from app.settings import load_settings


def _get_zone(name: str) -> dt.tzinfo | None:
    """Resolve timezone names, with UTC and common Asia zones available even
    when the Windows host has no tzdata package installed."""
    raw = str(name or "").strip()
    if raw.upper() in ("UTC", "Z", "GMT", "ETC/UTC"):
        return dt.timezone.utc
    try:
        return ZoneInfo(raw)
    except (ZoneInfoNotFoundError, ValueError):
        fixed = {
            "Asia/Shanghai": 8,
            "Asia/Chongqing": 8,
            "Asia/Hong_Kong": 8,
            "Asia/Taipei": 8,
            "Asia/Tokyo": 9,
            "Asia/Seoul": 9,
            "Asia/Singapore": 8,
        }
        if raw in fixed:
            return dt.timezone(dt.timedelta(hours=fixed[raw]), raw)
        return None


def _ro_connect(path: Path) -> sqlite3.Connection:
    resolved = Path(path).resolve()
    uri = "file:" + quote(resolved.as_posix(), safe="/:") + "?mode=ro"
    conn = sqlite3.connect(uri, uri=True, timeout=5.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA query_only=ON")
    return conn


def _summary(values: list[float]) -> dict[str, Any]:
    if not values:
        return {"count": 0, "mean_s": None, "p50_s": None, "p95_s": None, "p99_s": None}
    ordered = sorted(values)

    def pct(p: float) -> float:
        if not ordered:
            return 0.0
        idx = max(0, min(len(ordered) - 1, math.ceil(p * len(ordered)) - 1))
        return ordered[idx]

    return {
        "count": len(ordered),
        "mean_s": round(sum(ordered) / len(ordered), 3),
        "p50_s": round(pct(0.50), 3),
        "p95_s": round(pct(0.95), 3),
        "p99_s": round(pct(0.99), 3),
    }


def _add_metric(store: dict[str, list[float]], name: str, seconds: float) -> bool:
    if seconds < 0:
        return False
    store.setdefault(name, []).append(seconds)
    return True


def parse_quiet_windows(values: list[str] | None) -> list[tuple[int, int]]:
    windows: list[tuple[int, int]] = []
    for raw in values or []:
        for piece in str(raw).split(","):
            piece = piece.strip()
            if not piece:
                continue
            if "-" not in piece:
                raise ValueError("quiet window 格式应为 HH:MM-HH:MM")
            start_s, end_s = piece.split("-", 1)
            def _minutes(value: str) -> int:
                parts = value.strip().split(":")
                if len(parts) != 2:
                    raise ValueError("quiet window 时间格式应为 HH:MM")
                try:
                    hour, minute = int(parts[0]), int(parts[1])
                except ValueError as exc:
                    raise ValueError("quiet window 时间必须为数字") from exc
                if not (0 <= hour <= 23 and 0 <= minute <= 59):
                    raise ValueError("quiet window 时间超出范围")
                return hour * 60 + minute
            windows.append((_minutes(start_s), _minutes(end_s)))
    return windows


def _overlaps_quiet(
    timestamps: list[dt.datetime | None],
    windows: list[tuple[int, int]],
    tz_name: str,
) -> bool:
    if not windows:
        return False
    points = sorted(ts for ts in timestamps if ts is not None)
    if not points:
        return False
    tz = _get_zone(tz_name)
    if tz is None:
        raise ValueError(f"未知时区: {tz_name}")
    start = points[0]
    end = points[-1]
    day = start.astimezone(tz).date() - dt.timedelta(days=1)
    last_day = end.astimezone(tz).date() + dt.timedelta(days=1)
    while day <= last_day:
        for win_start, win_end in windows:
            s = dt.datetime.combine(
                day,
                dt.time(win_start // 60, win_start % 60),
                tzinfo=tz,
            )
            e_day = day + (dt.timedelta(days=1) if win_end <= win_start else dt.timedelta(0))
            e = dt.datetime.combine(
                e_day,
                dt.time(win_end // 60, win_end % 60),
                tzinfo=tz,
            )
            s_utc = s.astimezone(dt.timezone.utc)
            e_utc = e.astimezone(dt.timezone.utc)
            if (start < e_utc and end > s_utc) or (s_utc <= start < e_utc):
                return True
        day += dt.timedelta(days=1)
    return False


def _parse_local_first_seen(value: str | None, tz_name: str) -> dt.datetime | None:
    raw = str(value or "").strip()
    if not raw:
        return None
    try:
        parsed_strptime = dt.datetime.strptime(raw, "%Y-%m-%d %H:%M:%S")
    except ValueError:
        return analysis_contract.parse_utc(raw)
    tz = _get_zone(tz_name)
    if tz is None:
        return None
    return parsed_strptime.replace(tzinfo=tz).astimezone(dt.timezone.utc)


def _load_crawler_commit_data(db_path: Path) -> dict[str, Any]:
    if not Path(db_path).exists():
        raise ValueError("crawler 数据库不存在")
    try:
        conn = _ro_connect(Path(db_path))
    except sqlite3.Error as exc:
        raise ValueError(f"无法只读打开 crawler 数据库: {type(exc).__name__}") from exc
    try:
        tables = {
            str(r[0])
            for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
        }
        outbox: dict[str, list[dict[str, Any]]] = {}
        if "article_outbox" in tables:
            for r in conn.execute(
                "SELECT article_id, content_hash, hash_version, created_at, status"
                " FROM article_outbox"
            ):
                outbox.setdefault(str(r["article_id"]), []).append(
                    {
                        "content_hash": str(r["content_hash"] or ""),
                        "hash_version": str(r["hash_version"] or ""),
                        "created_at": str(r["created_at"] or ""),
                        "status": str(r["status"] or ""),
                    }
                )
        articles: dict[str, dict[str, Any]] = {}
        if "articles" in tables:
            cols = {str(r["name"]) for r in conn.execute("PRAGMA table_info(articles)")}
            if {"article_id", "first_seen_at"} <= cols:
                tz_col = "timezone" if "timezone" in cols else "'' AS timezone"
                for r in conn.execute(
                    f"SELECT article_id, first_seen_at, {tz_col} FROM articles"
                ):
                    articles[str(r["article_id"])] = {
                        "first_seen_at": r["first_seen_at"],
                        "timezone": r["timezone"],
                    }
        return {"outbox": outbox, "articles": articles, "has_outbox": "article_outbox" in tables}
    except sqlite3.Error as exc:
        raise ValueError(f"读取 crawler 数据库失败: {type(exc).__name__}") from exc
    finally:
        conn.close()


def _commit_for_row(
    row: dict[str, Any], crawler: dict[str, Any] | None
) -> dt.datetime | None:
    if crawler is None:
        return None
    aid = str(row.get("article_id") or "")
    content_hash = str(row.get("content_hash") or "")
    hash_version = str(row.get("hash_version") or "")
    entries = crawler.get("outbox", {}).get(aid, [])
    matches = [
        e for e in entries
        if e.get("content_hash") == content_hash and e.get("hash_version") == hash_version
    ]
    if not matches and entries:
        matches = entries
    parsed_times: list[dt.datetime] = []
    for entry in matches:
        parsed = analysis_contract.parse_utc(entry.get("created_at"))
        if parsed is not None:
            parsed_times.append(parsed)
    if parsed_times:
        return min(parsed_times)
    art = crawler.get("articles", {}).get(aid)
    if art:
        tz_name = str(art.get("timezone") or "")
        return _parse_local_first_seen(art.get("first_seen_at"), tz_name)
    return None


def build_freshness_report(
    conn: sqlite3.Connection,
    *,
    since: dt.datetime,
    until: dt.datetime,
    group_by: tuple[str, ...] = ("source",),
    quiet_windows: list[tuple[int, int]] | None = None,
    timezone: str = "UTC",
    crawler: dict[str, Any] | None = None,
    now: dt.datetime | None = None,
    future_tolerance_seconds: int = 300,
    max_published_age_days: int = 3650,
) -> dict[str, Any]:
    now_dt = now or dt.datetime.now(dt.timezone.utc)
    if now_dt.tzinfo is None:
        now_dt = now_dt.replace(tzinfo=dt.timezone.utc)
    since_dt = since if since.tzinfo else since.replace(tzinfo=dt.timezone.utc)
    until_dt = until if until.tzinfo else until.replace(tzinfo=dt.timezone.utc)
    allowed_groups = {"source", "state", "start_kind", "analysis_version"}
    group_by = tuple(group_by)
    bad = [g for g in group_by if g not in allowed_groups]
    if bad:
        raise ValueError("不支持的 group-by 字段: " + ", ".join(bad))
    windows = quiet_windows or []
    if _get_zone(timezone) is None:
        raise ValueError(f"未知时区: {timezone}")

    table_names = {
        str(r[0]) for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
    }
    required = {"analyzed_articles", "analysis_stage_runs"}
    missing = sorted(required - table_names)
    if missing:
        raise ValueError("insight 库缺少表: " + ", ".join(missing))

    # 只投影报告实际读取的列：body/body_html/raw_content/input_parts_json 等大字段
    # 一旦被 SELECT * 读入就会随全表行堆在内存里。游标逐行迭代，不构造 list[dict]。
    analyzed_columns = (
        "article_id",
        "source",
        "analysis_state",
        "analysis_version",
        "analyzed_at",
        "ingested_at",
        "published_at_utc",
        "published_at",
        "content_hash",
        "hash_version",
    )
    existing_columns = {
        str(r[1]) for r in conn.execute("PRAGMA table_info(analyzed_articles)")
    }
    selected_columns = [c for c in analyzed_columns if c in existing_columns]
    analyzed_sql = (
        "SELECT " + ", ".join(selected_columns) + " FROM analyzed_articles"
        if selected_columns
        else "SELECT 1 FROM analyzed_articles"
    )
    analyzed_rows = conn.execute(analyzed_sql)
    stage_rows: dict[str, list[dict[str, Any]]] = {}
    for r in conn.execute(
        "SELECT article_id, stage, status, engine, degraded, content_hash, hash_version,"
        " queued_at, created_at, started_at, finished_at, updated_at"
        " FROM analysis_stage_runs"
    ):
        stage_rows.setdefault(str(r["article_id"]), []).append(dict(r))

    counts = {
        "rows": 0,
        "available": 0,
        "complete": 0,
        "degraded": 0,
        "legacy": 0,
        "pending_refresh": 0,
        "missing_published": 0,
        "missing_commit": 0,
        "missing_ingest": 0,
        "missing_analyzed": 0,
        "invalid_timestamp": 0,
        "clock_anomaly": 0,
        "suspect_published": 0,
        "missing_start": 0,
        "quiet_excluded": 0,
    }
    raw_samples: dict[tuple[Any, ...], dict[str, list[float]]] = {}
    adj_samples: dict[tuple[Any, ...], dict[str, list[float]]] = {}
    raw_stage: dict[tuple[Any, ...], dict[str, list[float]]] = {}
    adj_stage: dict[tuple[Any, ...], dict[str, list[float]]] = {}
    group_counts: dict[tuple[Any, ...], int] = {}
    adj_group_counts: dict[tuple[Any, ...], int] = {}
    raw_group_meta: dict[tuple[Any, ...], dict[str, int]] = {}
    adj_group_meta: dict[tuple[Any, ...], dict[str, int]] = {}
    raw_stage_meta: dict[tuple[Any, ...], dict[str, Any]] = {}
    adj_stage_meta: dict[tuple[Any, ...], dict[str, Any]] = {}

    def _empty_group_meta() -> dict[str, int]:
        return {
            "rows": 0,
            "missing_commit": 0,
            "missing_ingest": 0,
            "missing_published": 0,
            "degraded": 0,
            "suspect_published": 0,
            "legacy": 0,
        }

    def _empty_stage_meta() -> dict[str, Any]:
        return {
            "stage_rows": 0,
            "missing": 0,
            "degraded": 0,
            "error_count": 0,
            "status_counts": {},
        }

    def group_key_for(row: dict[str, Any], start_kind: str) -> tuple[Any, ...]:
        values = []
        for token in group_by:
            if token == "source":
                values.append(str(row.get("source") or ""))
            elif token == "state":
                values.append(str(row.get("analysis_state") or "legacy"))
            elif token == "start_kind":
                values.append(start_kind)
            elif token == "analysis_version":
                values.append(str(row.get("analysis_version") or ""))
        return tuple(values)

    for db_row in analyzed_rows:
        row = dict(db_row)
        analyzed_raw = row.get("analyzed_at")
        analyzed_dt = analysis_contract.parse_utc(analyzed_raw)
        if analyzed_dt is None:
            if analyzed_raw:
                counts["invalid_timestamp"] += 1
            continue
        if analyzed_dt < since_dt or analyzed_dt >= until_dt:
            continue
        counts["rows"] += 1
        state = str(row.get("analysis_state") or "legacy")
        if state == "complete":
            counts["complete"] += 1
        elif state == "degraded":
            counts["degraded"] += 1
        elif state == "legacy":
            counts["legacy"] += 1
        else:
            counts["pending_refresh"] += 1
        available = state in ("complete", "degraded")
        if available:
            counts["available"] += 1
        ingest_dt = analysis_contract.parse_utc(row.get("ingested_at"))
        if ingest_dt is None:
            counts["missing_ingest"] += 1
        commit_dt = _commit_for_row(row, crawler)
        if commit_dt is None:
            counts["missing_commit"] += 1
        pub_raw = row.get("published_at_utc") or row.get("published_at")
        pub_dt = analysis_contract.parse_utc(pub_raw) if pub_raw else None
        if not pub_raw:
            counts["missing_published"] += 1
        elif pub_dt is None:
            counts["invalid_timestamp"] += 1
        suspect = False
        if pub_dt is not None:
            if pub_dt > now_dt + dt.timedelta(seconds=future_tolerance_seconds):
                suspect = True
            elif commit_dt is not None and pub_dt < commit_dt - dt.timedelta(days=max_published_age_days):
                suspect = True
            elif pub_dt.year < 2000:
                suspect = True
            if suspect:
                counts["suspect_published"] += 1
        if pub_dt is not None and not suspect:
            start_kind = "published"
            start_dt: dt.datetime | None = pub_dt
        elif commit_dt is not None:
            start_kind = "discovered"
            start_dt = commit_dt
        else:
            start_kind = "missing"
            start_dt = None
            counts["missing_start"] += 1
        group_key = group_key_for(row, start_kind)
        group_counts[group_key] = group_counts.get(group_key, 0) + 1
        group_meta = raw_group_meta.setdefault(group_key, _empty_group_meta())
        group_meta["rows"] += 1
        if commit_dt is None:
            group_meta["missing_commit"] += 1
        if ingest_dt is None:
            group_meta["missing_ingest"] += 1
        if not pub_raw:
            group_meta["missing_published"] += 1
        if state == "degraded":
            group_meta["degraded"] += 1
        if suspect:
            group_meta["suspect_published"] += 1
        if state == "legacy":
            group_meta["legacy"] += 1
        timestamps = [start_dt, commit_dt, ingest_dt, analyzed_dt]
        quiet_excluded = _overlaps_quiet(timestamps, windows, timezone)
        if quiet_excluded:
            counts["quiet_excluded"] += 1
        stores = [raw_samples.setdefault(group_key, {})]
        if not quiet_excluded:
            adj_group_counts[group_key] = adj_group_counts.get(group_key, 0) + 1
            stores.append(adj_samples.setdefault(group_key, {}))
            adj_group_meta[group_key] = dict(
                group_meta,
                rows=adj_group_meta.get(group_key, {}).get("rows", 0) + 1,
                missing_commit=adj_group_meta.get(group_key, {}).get("missing_commit", 0)
                + (1 if commit_dt is None else 0),
                missing_ingest=adj_group_meta.get(group_key, {}).get("missing_ingest", 0)
                + (1 if ingest_dt is None else 0),
                missing_published=adj_group_meta.get(group_key, {}).get("missing_published", 0)
                + (1 if not pub_raw else 0),
                degraded=adj_group_meta.get(group_key, {}).get("degraded", 0)
                + (1 if state == "degraded" else 0),
                suspect_published=adj_group_meta.get(group_key, {}).get("suspect_published", 0)
                + (1 if suspect else 0),
                legacy=adj_group_meta.get(group_key, {}).get("legacy", 0)
                + (1 if state == "legacy" else 0),
            )
        anomaly = False
        def add(name: str, seconds: float, _stores: list[dict[str, list[float]]] = stores) -> None:
            nonlocal anomaly
            if seconds < 0:
                anomaly = True
                return
            for store in _stores:
                _add_metric(store, name, seconds)
        if start_kind == "published" and start_dt and commit_dt:
            add("published_to_commit", (commit_dt - start_dt).total_seconds())
        if commit_dt and ingest_dt:
            add("commit_to_ingest", (ingest_dt - commit_dt).total_seconds())
        if ingest_dt and analyzed_dt and available:
            add("ingest_to_analyzed", (analyzed_dt - ingest_dt).total_seconds())
        if start_dt and analyzed_dt and available:
            metric = "end_to_end_published" if start_kind == "published" else "end_to_end_discovered"
            add(metric, (analyzed_dt - start_dt).total_seconds())
        if anomaly:
            counts["clock_anomaly"] += 1
        # stage metrics for this row's current projection hash
        content_hash = str(row.get("content_hash") or "")
        hash_version = str(row.get("hash_version") or "")
        if content_hash:
            latest_by_stage: dict[str, dict[str, Any]] = {}
            for sr in stage_rows.get(str(row.get("article_id") or ""), []):
                if (
                    str(sr.get("content_hash") or "") != content_hash
                    or str(sr.get("hash_version") or "") != hash_version
                ):
                    continue
                prev = latest_by_stage.get(str(sr.get("stage") or ""))
                if prev is None or str(sr.get("updated_at") or "") > str(prev.get("updated_at") or ""):
                    latest_by_stage[str(sr.get("stage") or "")] = sr
            for stage, sr in latest_by_stage.items():
                engine = str(sr.get("engine") or "")
                stage_key = (*group_key, stage, engine)
                sstore_raw = raw_stage.setdefault(
                    stage_key, {}
                )
                stage_stores = [sstore_raw]
                smeta = raw_stage_meta.setdefault(stage_key, _empty_stage_meta())
                smeta["stage_rows"] += 1
                status_val = str(sr.get("status") or "")
                smeta["status_counts"][status_val] = smeta["status_counts"].get(status_val, 0) + 1
                if int(sr.get("degraded") or 0) == 1:
                    smeta["degraded"] += 1
                if status_val in ("failed", "retryable"):
                    smeta["error_count"] += 1
                queued_dt = analysis_contract.parse_utc(sr.get("queued_at") or sr.get("created_at"))
                started_dt = analysis_contract.parse_utc(sr.get("started_at"))
                finished_dt = analysis_contract.parse_utc(sr.get("finished_at"))
                if (
                    ingest_dt is None
                    or (status_val in ("succeeded", "skipped") and finished_dt is None)
                ):
                    smeta["missing"] += 1
                adj_smeta = None
                if not quiet_excluded:
                    stage_stores.append(
                        adj_stage.setdefault(stage_key, {})
                    )
                    adj_smeta = adj_stage_meta.setdefault(stage_key, _empty_stage_meta())
                    adj_smeta["stage_rows"] += 1
                    adj_smeta["status_counts"][status_val] = (
                        adj_smeta["status_counts"].get(status_val, 0) + 1
                    )
                    if int(sr.get("degraded") or 0) == 1:
                        adj_smeta["degraded"] += 1
                    if status_val in ("failed", "retryable"):
                        adj_smeta["error_count"] += 1
                    if (
                        ingest_dt is None
                        or (status_val in ("succeeded", "skipped") and finished_dt is None)
                    ):
                        adj_smeta["missing"] += 1
                def add_stage(
                    name: str,
                    seconds: float,
                    _stores: list[dict[str, list[float]]] = stage_stores,
                ) -> None:
                    if seconds < 0:
                        return
                    for store in _stores:
                        _add_metric(store, name, seconds)
                if ingest_dt and finished_dt and sr.get("status") in ("succeeded", "skipped"):
                    add_stage("ingest_to_stage_done", (finished_dt - ingest_dt).total_seconds())
                if finished_dt and started_dt:
                    add_stage("stage_exec", (finished_dt - started_dt).total_seconds())
                if started_dt and queued_dt:
                    add_stage("stage_queue_wait", (started_dt - queued_dt).total_seconds())

    group_tokens = group_by
    def groups_from(
        samples: dict[tuple[Any, ...], dict[str, list[float]]],
        counts_map: dict[tuple[Any, ...], int],
        meta_map: dict[tuple[Any, ...], dict[str, int]],
        stage_meta_map: dict[tuple[Any, ...], dict[str, Any]],
    ) -> list[dict[str, Any]]:
        out = []
        for key in sorted(samples.keys(), key=lambda k: tuple(str(x) for x in k)):
            group = {token: key[i] for i, token in enumerate(group_tokens)}
            metrics = {name: _summary(vals) for name, vals in sorted(samples[key].items())}
            meta = meta_map.get(key, _empty_group_meta())
            stage_total = 0
            stage_errors = 0
            prefix = key
            for skey, smeta in stage_meta_map.items():
                if skey[: len(group_tokens)] == prefix:
                    stage_total += int(smeta.get("stage_rows", 0))
                    stage_errors += int(smeta.get("error_count", 0))
            error_rate = round(stage_errors / stage_total, 4) if stage_total else 0.0
            out.append(
                {
                    "group": group,
                    "count": counts_map.get(key, 0),
                    "counts": meta,
                    "missing_commit": meta.get("missing_commit", 0),
                    "missing_ingest": meta.get("missing_ingest", 0),
                    "degraded": meta.get("degraded", 0),
                    "suspect_published": meta.get("suspect_published", 0),
                    "error_rate": error_rate,
                    "metrics": metrics,
                }
            )
        return out

    def stage_groups_from(
        samples: dict[tuple[Any, ...], dict[str, list[float]]],
        meta_map: dict[tuple[Any, ...], dict[str, Any]],
    ) -> list[dict[str, Any]]:
        out = []
        for key in sorted(samples.keys(), key=lambda k: tuple(str(x) for x in k)):
            group = {token: key[i] for i, token in enumerate(group_tokens)}
            stage = key[len(group_tokens)]
            engine = key[len(group_tokens) + 1]
            metrics = {name: _summary(vals) for name, vals in sorted(samples[key].items())}
            meta = meta_map.get(key, _empty_stage_meta())
            stage_rows_count = int(meta.get("stage_rows", 0))
            errors = int(meta.get("error_count", 0))
            out.append(
                {
                    "group": group,
                    "stage": stage,
                    "engine": engine,
                    "count": stage_rows_count,
                    "stage_rows": stage_rows_count,
                    "metric_sample_count": sum(m["count"] for m in metrics.values()),
                    "missing": int(meta.get("missing", 0)),
                    "degraded": int(meta.get("degraded", 0)),
                    "error_count": errors,
                    "error_rate": round(errors / stage_rows_count, 4) if stage_rows_count else 0.0,
                    "status_counts": dict(meta.get("status_counts", {})),
                    "metrics": metrics,
                }
            )
        return out

    overall_raw = {
        name: _summary(vals)
        for name, vals in _merge_samples(raw_samples).items()
    }
    overall_adj = {
        name: _summary(vals)
        for name, vals in _merge_samples(adj_samples).items()
    }
    notes: list[str] = []
    if crawler is None:
        notes.append("未提供 --crawler-db：commit 段与 discovered 起点缺失（missing_commit 单独计数）")
    elif not crawler.get("has_outbox"):
        notes.append("crawler 库无 article_outbox：commit 使用 articles.first_seen_at（需有效 timezone）")
    if windows:
        notes.append("adjusted 口径排除与已声明 quiet window 重叠的样本；raw 保持原始口径")
    report = {
        "as_of": analysis_contract.format_utc(now_dt),
        "window": {
            "since": analysis_contract.format_utc(since_dt),
            "until": analysis_contract.format_utc(until_dt),
        },
        "group_by": list(group_tokens),
        "quiet_window": {
            "windows": [
                f"{s // 60:02d}:{s % 60:02d}-{e // 60:02d}:{e % 60:02d}"
                for s, e in windows
            ],
            "timezone": timezone,
        },
        "counts": counts,
        "raw": {
            "overall": overall_raw,
            "groups": groups_from(raw_samples, group_counts, raw_group_meta, raw_stage_meta),
            "stage_groups": stage_groups_from(raw_stage, raw_stage_meta),
        },
        "adjusted": {
            "excluded": counts["quiet_excluded"],
            "overall": overall_adj,
            "groups": groups_from(
                adj_samples, adj_group_counts, adj_group_meta, adj_stage_meta
            ),
            "stage_groups": stage_groups_from(adj_stage, adj_stage_meta),
        },
        "notes": notes,
    }
    return report


def _merge_samples(samples: dict[tuple[Any, ...], dict[str, list[float]]]) -> dict[str, list[float]]:
    merged: dict[str, list[float]] = {}
    for store in samples.values():
        for name, values in store.items():
            merged.setdefault(name, []).extend(values)
    return merged


def run_freshness_report(
    insight_db: Path,
    *,
    settings: Any | None = None,
    since: dt.datetime | None = None,
    until: dt.datetime | None = None,
    days: int = 7,
    group_by: tuple[str, ...] = ("source",),
    quiet_windows: list[tuple[int, int]] | None = None,
    timezone: str = "UTC",
    crawler_db: Path | None = None,
    now: dt.datetime | None = None,
) -> dict[str, Any]:
    now_dt = now or dt.datetime.now(dt.timezone.utc)
    if now_dt.tzinfo is None:
        now_dt = now_dt.replace(tzinfo=dt.timezone.utc)
    until_dt = until or now_dt
    if until_dt.tzinfo is None:
        until_dt = until_dt.replace(tzinfo=dt.timezone.utc)
    since_dt = since or (until_dt - dt.timedelta(days=days))
    if since_dt.tzinfo is None:
        since_dt = since_dt.replace(tzinfo=dt.timezone.utc)
    if since_dt >= until_dt:
        raise ValueError("时间窗无效：since 必须早于 until")
    if not Path(insight_db).exists():
        raise ValueError("insight 数据库不存在")
    crawler = _load_crawler_commit_data(Path(crawler_db)) if crawler_db else None
    try:
        conn = _ro_connect(Path(insight_db))
    except sqlite3.Error as exc:
        raise ValueError(f"无法只读打开 insight 数据库: {type(exc).__name__}") from exc
    try:
        return build_freshness_report(
            conn,
            since=since_dt,
            until=until_dt,
            group_by=group_by,
            quiet_windows=quiet_windows,
            timezone=timezone,
            crawler=crawler,
            now=now_dt,
        )
    except sqlite3.Error as exc:
        raise ValueError(f"读取 insight 数据库失败: {type(exc).__name__}") from exc
    finally:
        conn.close()


def _format_table(report: dict[str, Any]) -> str:
    lines = [
        f"freshness window {report['window']['since']} .. {report['window']['until']}",
        "counts: " + ", ".join(f"{k}={v}" for k, v in report["counts"].items()),
    ]
    for entry in report["raw"]["groups"]:
        g = ",".join(f"{k}={v}" for k, v in entry["group"].items())
        lines.append(f"[{g}] rows={entry['count']}")
        for name, summary in entry["metrics"].items():
            lines.append(
                f"  {name}: n={summary['count']} mean={summary['mean_s']} "
                f"p50={summary['p50_s']} p95={summary['p95_s']} p99={summary['p99_s']}"
            )
    if report["adjusted"]["excluded"]:
        lines.append(f"adjusted excluded={report['adjusted']['excluded']}")
    for note in report.get("notes", []):
        lines.append(f"note: {note}")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m app.freshness")
    parser.add_argument("--insight-db", default=None)
    parser.add_argument("--crawler-db", default=None)
    parser.add_argument("--since", default=None)
    parser.add_argument("--until", default=None)
    parser.add_argument("--days", type=int, default=7)
    parser.add_argument("--group-by", default="source")
    parser.add_argument("--quiet-window", action="append", default=[])
    parser.add_argument("--timezone", default="UTC")
    parser.add_argument("--format", choices=("json", "table"), default="json")
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args(argv)
    try:
        if args.days <= 0:
            raise ValueError("days 必须大于 0")
        group_by = tuple(p.strip() for p in args.group_by.split(",") if p.strip())
        if not group_by:
            raise ValueError("--group-by 不能为空")
        windows = parse_quiet_windows(args.quiet_window)
        since = analysis_contract.parse_utc(args.since) if args.since else None
        until = analysis_contract.parse_utc(args.until) if args.until else None
        if args.since and since is None:
            raise ValueError("--since 时间格式无效")
        if args.until and until is None:
            raise ValueError("--until 时间格式无效")
        settings = load_settings()
        report = run_freshness_report(
            Path(args.insight_db) if args.insight_db else settings.db_path,
            settings=settings,
            since=since,
            until=until,
            days=args.days,
            group_by=group_by,
            quiet_windows=windows,
            timezone=args.timezone,
            crawler_db=Path(args.crawler_db) if args.crawler_db else None,
        )
    except (ValueError, OSError) as exc:
        print(json.dumps({"error": str(exc)}, ensure_ascii=False), file=sys.stderr)
        return 2
    fmt = "json" if args.json else args.format
    if fmt == "table":
        print(_format_table(report))
    else:
        print(json.dumps(report, ensure_ascii=False, sort_keys=True))
    return 0
