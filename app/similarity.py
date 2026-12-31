"""WP7 near-duplicate hints (simhash) on top of WP3 strict content hashes.

Strict content hash reuse is already handled by WP3/WP4 stage keys and the
persistent stage cache.  This module only produces *hints* for human/report
inspection: it never merges, hides, relabels or deletes user-visible articles.
"""

from __future__ import annotations

import hashlib
import re
import sqlite3
import unicodedata
from typing import Any

from app import analysis_contract
from app.input_budget import normalize_plain_text

SIMHASH_METHOD = "simhash64-v1"
MINHASH_METHOD = "minhash32-v1"
DEFAULT_SIMHASH_THRESHOLD = 8
DEFAULT_MINHASH_SIMILARITY = 0.8


def _normalize_similarity_text(text: Any) -> str:
    raw = unicodedata.normalize("NFKC", "" if text is None else str(text)).lower()
    return normalize_plain_text(raw)


def _shingles(text: str) -> list[str]:
    normalized = re.sub(r"\s+", "", _normalize_similarity_text(text))
    normalized = re.sub(r"[^0-9a-z\u4e00-\u9fff]+", "", normalized)
    if not normalized:
        return []
    if len(normalized) == 1:
        return [normalized]
    size = 3 if len(normalized) >= 3 else 2
    return [normalized[i : i + size] for i in range(0, len(normalized) - size + 1)]


def _token_hash(token: str) -> int:
    return int.from_bytes(hashlib.sha256(token.encode("utf-8")).digest()[:8], "big")


def simhash64(text: Any) -> int:
    """Deterministic 64-bit simhash (char 3-grams; 2-grams for short text)."""
    tokens = _shingles(text)
    if not tokens:
        return 0
    weights = [0] * 64
    for token in tokens:
        hashed = _token_hash(token)
        for bit in range(64):
            if (hashed >> bit) & 1:
                weights[bit] += 1
            else:
                weights[bit] -= 1
    out = 0
    for bit, value in enumerate(weights):
        if value > 0:
            out |= 1 << bit
    return out


def hamming_distance(a: int, b: int, bits: int = 64) -> int:
    mask = (1 << bits) - 1
    return int((int(a) ^ int(b)) & mask).bit_count()


def simhash_similarity(a: int, b: int) -> float:
    return 1.0 - (hamming_distance(a, b) / 64.0)


def minhash_signature(text: Any, *, num_perm: int = 32) -> tuple[int, ...]:
    """Deterministic MinHash signature over the same shingle set (32 perms)."""
    tokens = _shingles(text)
    if not tokens or num_perm <= 0:
        return tuple(0 for _ in range(max(0, num_perm)))
    token_hashes = [_token_hash(t) for t in tokens]
    signature: list[int] = []
    for seed in range(num_perm):
        salt = hashlib.sha256(f"mh:{seed}".encode()).digest()
        salt_int = int.from_bytes(salt[:8], "big")
        best = min(((h ^ salt_int) % ((1 << 61) - 1)) for h in token_hashes)
        signature.append(best)
    return tuple(signature)


def minhash_jaccard(a: tuple[int, ...], b: tuple[int, ...]) -> float:
    if not a or len(a) != len(b):
        return 0.0
    return sum(1 for x, y in zip(a, b, strict=True) if x == y) / len(a)


def strict_content_hash(
    *,
    namespace: str = "news",
    source: str = "",
    title: str = "",
    list_title: str = "",
    body: str = "",
    published_at: str = "",
    published_at_utc: str = "",
) -> tuple[str, str]:
    """WP3 strict hash (aligned with ingest/analysis_contract, never a new format)."""
    snapshot = analysis_contract.compute_analysis_snapshot(
        namespace=namespace,
        source=source,
        title=title,
        list_title=list_title,
        content=body,
        raw_content=body,
        publish_time=published_at,
        publish_time_utc=published_at_utc,
    )
    return str(snapshot["content_hash"]), str(snapshot["hash_version"])


def near_duplicate_pairs(
    items: list[dict[str, Any]],
    *,
    threshold: int = DEFAULT_SIMHASH_THRESHOLD,
    use_minhash: bool = False,
    minhash_similarity: float = DEFAULT_MINHASH_SIMILARITY,
) -> list[dict[str, Any]]:
    """Return hint pairs among items; never mutates items or merges rows."""
    prepared: list[dict[str, Any]] = []
    for item in items:
        title = str(item.get("title") or "")
        body = str(item.get("body") or "")
        text = f"{title}\n{body}".strip()
        has_text = bool(_shingles(text))
        prepared.append(
            {
                "article_id": str(item.get("article_id") or ""),
                "content_hash": str(item.get("content_hash") or ""),
                "has_text": has_text,
                "simhash": simhash64(text),
                "minhash": minhash_signature(text) if use_minhash else (),
            }
        )
    pairs: list[dict[str, Any]] = []
    for i in range(len(prepared)):
        for j in range(i + 1, len(prepared)):
            a = prepared[i]
            b = prepared[j]
            if not a["article_id"] or not b["article_id"] or a["article_id"] == b["article_id"]:
                continue
            if not a.get("has_text") or not b.get("has_text"):
                # Empty/whitespace/punctuation-only documents have no shingles;
                # never emit a spurious distance=0 near-duplicate pair for them.
                continue
            distance = hamming_distance(int(a["simhash"]), int(b["simhash"]))
            match = distance <= int(threshold)
            mh_sim = 0.0
            if use_minhash:
                mh_sim = minhash_jaccard(a["minhash"], b["minhash"])
                match = match or mh_sim >= float(minhash_similarity)
            if not match:
                continue
            ids = sorted((a["article_id"], b["article_id"]))
            pairs.append(
                {
                    "article_id": ids[0],
                    "candidate_article_id": ids[1],
                    "method": SIMHASH_METHOD,
                    "distance": distance,
                    "similarity": round(simhash_similarity(a["simhash"], b["simhash"]), 4),
                    "minhash_similarity": round(mh_sim, 4) if use_minhash else None,
                    "exact_match": bool(
                        a["content_hash"]
                        and b["content_hash"]
                        and a["content_hash"] == b["content_hash"]
                    ),
                    "simhash_a": int(a["simhash"]),
                    "simhash_b": int(b["simhash"]),
                }
            )
    pairs.sort(key=lambda p: (int(p["distance"]), p["article_id"], p["candidate_article_id"]))
    return pairs


def _record_hint(
    conn: sqlite3.Connection,
    *,
    namespace: str,
    pair: dict[str, Any],
    detected_at: str,
) -> None:
    conn.execute(
        "INSERT INTO near_duplicate_hints"
        " (namespace, article_id, candidate_article_id, method, distance, similarity,"
        "  exact_match, article_content_hash, candidate_content_hash, detected_at)"
        " VALUES (?,?,?,?,?,?,?,?,?,?)"
        " ON CONFLICT(namespace, article_id, candidate_article_id, method) DO UPDATE SET"
        "  distance=excluded.distance, similarity=excluded.similarity,"
        "  exact_match=excluded.exact_match,"
        "  article_content_hash=excluded.article_content_hash,"
        "  candidate_content_hash=excluded.candidate_content_hash,"
        "  detected_at=excluded.detected_at",
        (
            namespace,
            pair["article_id"],
            pair["candidate_article_id"],
            str(pair.get("method") or SIMHASH_METHOD),
            int(pair["distance"]),
            float(pair["similarity"]),
            1 if pair.get("exact_match") else 0,
            str(pair.get("article_content_hash") or ""),
            str(pair.get("candidate_content_hash") or ""),
            detected_at,
        ),
    )


def _now_utc() -> str:
    return analysis_contract.format_utc()


def detect_for_article(
    conn: sqlite3.Connection,
    *,
    article_id: str,
    title: str,
    body: str,
    namespace: str = "news",
    threshold: int = DEFAULT_SIMHASH_THRESHOLD,
    max_candidates: int = 2000,
    content_hash: str | None = None,
    record_hints: bool = True,
    now: str | None = None,
) -> list[dict[str, Any]]:
    """Find near-duplicate candidates for one article; write hints only.

    No article row is modified or merged.  Exact content-hash matches are
    reported as `exact_match=True` hints and left to WP3/WP4 deterministic
    stage reuse; this function never deletes the separate announcement row.
    Current/candidate content hashes are read from the DB (or passed in) so
    exact_match and stored hash columns are populated.
    """
    limit = max(1, int(max_candidates))
    current_hash = str(content_hash or "")
    if not current_hash:
        try:
            cur = conn.execute(
                "SELECT content_hash, source, title, body, published_at, published_at_utc"
                " FROM analyzed_articles WHERE article_id = ?",
                (article_id,),
            ).fetchone()
        except sqlite3.Error:
            cur = None
        if cur is not None:
            current_hash = str(cur["content_hash"] or "")
            if not current_hash:
                current_hash, _hv = strict_content_hash(
                    namespace=namespace,
                    source=str(cur["source"] or ""),
                    title=str(cur["title"] or ""),
                    list_title="",
                    body=str(cur["body"] or ""),
                    published_at=str(cur["published_at"] or ""),
                    published_at_utc=str(cur["published_at_utc"] or ""),
                )
    rows = conn.execute(
        "SELECT article_id, source, title, body, content_hash, published_at, published_at_utc"
        " FROM analyzed_articles"
        " WHERE article_id <> ?"
        " ORDER BY COALESCE(published_at, analyzed_at) DESC, article_id DESC LIMIT ?",
        (article_id, limit),
    ).fetchall()
    items: list[dict[str, Any]] = [
        {
            "article_id": article_id,
            "title": title,
            "body": body,
            "content_hash": current_hash,
        }
    ]
    for row in rows:
        cand_hash = str(row["content_hash"] or "")
        if not cand_hash:
            cand_hash, _hv = strict_content_hash(
                namespace=namespace,
                source=str(row["source"] or ""),
                title=str(row["title"] or ""),
                list_title="",
                body=str(row["body"] or ""),
                published_at=str(row["published_at"] or ""),
                published_at_utc=str(row["published_at_utc"] or ""),
            )
        items.append(
            {
                "article_id": str(row["article_id"]),
                "title": str(row["title"] or ""),
                "body": str(row["body"] or ""),
                "content_hash": cand_hash,
            }
        )
    pairs = [
        p for p in near_duplicate_pairs(items, threshold=threshold)
        if article_id in (p["article_id"], p["candidate_article_id"])
    ]
    by_id = {item["article_id"]: item for item in items}
    for pair in pairs:
        a = by_id.get(pair["article_id"]) or {}
        b = by_id.get(pair["candidate_article_id"]) or {}
        pair["article_content_hash"] = str(a.get("content_hash") or "")
        pair["candidate_content_hash"] = str(b.get("content_hash") or "")
    stamp = now or _now_utc()
    if record_hints and pairs:
        try:
            for pair in pairs:
                _record_hint(conn, namespace=namespace, pair=pair, detected_at=stamp)
            conn.commit()
        except sqlite3.Error:
            conn.rollback()
    return pairs


def detect_with_settings(
    conn: sqlite3.Connection,
    settings: Any,
    *,
    article_id: str,
    title: str,
    body: str,
    namespace: str = "news",
    max_candidates: int = 200,
    content_hash: str | None = None,
) -> list[dict[str, Any]]:
    """Configured entry point: respects enabled/threshold settings (no merge)."""
    if not bool(getattr(settings, "near_duplicate_hints_enabled", True)):
        return []
    threshold = int(getattr(settings, "near_duplicate_simhash_threshold", DEFAULT_SIMHASH_THRESHOLD))
    threshold = max(0, min(64, threshold))
    return detect_for_article(
        conn,
        article_id=article_id,
        title=title,
        body=body,
        namespace=namespace,
        threshold=threshold,
        max_candidates=max_candidates,
        content_hash=content_hash,
    )


def scan_near_duplicates(
    conn: sqlite3.Connection,
    *,
    namespace: str = "news",
    threshold: int = DEFAULT_SIMHASH_THRESHOLD,
    max_articles: int = 500,
    record_hints: bool = True,
    now: str | None = None,
) -> list[dict[str, Any]]:
    """Scan recent analyzed articles for near-duplicate hint pairs (no merge)."""
    limit = max(2, int(max_articles))
    rows = conn.execute(
        "SELECT article_id, title, body, content_hash FROM analyzed_articles"
        " ORDER BY COALESCE(published_at, analyzed_at) DESC, article_id DESC LIMIT ?",
        (limit,),
    ).fetchall()
    items = [
        {
            "article_id": str(row["article_id"]),
            "title": str(row["title"] or ""),
            "body": str(row["body"] or ""),
            "content_hash": str(row["content_hash"] or ""),
        }
        for row in rows
    ]
    pairs = near_duplicate_pairs(items, threshold=threshold)
    by_id = {item["article_id"]: item for item in items}
    for pair in pairs:
        a = by_id.get(pair["article_id"]) or {}
        b = by_id.get(pair["candidate_article_id"]) or {}
        pair["article_content_hash"] = str(a.get("content_hash") or "")
        pair["candidate_content_hash"] = str(b.get("content_hash") or "")
    stamp = now or _now_utc()
    if record_hints and pairs:
        try:
            for pair in pairs:
                _record_hint(conn, namespace=namespace, pair=pair, detected_at=stamp)
            conn.commit()
        except sqlite3.Error:
            conn.rollback()
    return pairs


def hint_stats(conn: sqlite3.Connection) -> dict[str, Any]:
    """Aggregate hint counts (for report tool; safe when table is missing)."""
    try:
        row = conn.execute(
            "SELECT COUNT(*) AS total,"
            " SUM(CASE WHEN exact_match=1 THEN 1 ELSE 0 END) AS exact_matches,"
            " SUM(CASE WHEN exact_match=0 THEN 1 ELSE 0 END) AS near_matches,"
            " MIN(distance) AS min_distance, MAX(distance) AS max_distance"
            " FROM near_duplicate_hints"
        ).fetchone()
    except sqlite3.Error:
        return {"total": 0, "exact_matches": 0, "near_matches": 0, "min_distance": None, "max_distance": None}
    return {
        "total": int(row["total"] or 0) if row else 0,
        "exact_matches": int(row["exact_matches"] or 0) if row else 0,
        "near_matches": int(row["near_matches"] or 0) if row else 0,
        "min_distance": row["min_distance"] if row else None,
        "max_distance": row["max_distance"] if row else None,
    }
