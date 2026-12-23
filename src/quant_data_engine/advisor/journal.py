"""Advisor message journal writer.

Pilot data lives in ``quant_experiment.exp_advisor_messages`` per the
2026-12-11 experiment-data rule (registered with owner/purpose/expires_at in
``finance.experiment_registry``).  Promotion target is
``finance.advisor_messages`` once 20-30 samples show a useful scorecard.
"""

from __future__ import annotations

import hashlib
import json
import re
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Iterable, List, Mapping, Optional

COLLECTION_NAME = "exp_advisor_messages"
SCHEMA_VERSION = "advisor-journal-v1"
DEFAULT_EXPIRES_DAYS = 90
OWNER = {"repo": "quant-data-engine", "component": "advisor-journal"}
PURPOSE = (
    "Collect advisor messages, analysis answers and evidence snapshots for "
    "1/5/20-day scorecard validation before promotion to finance.advisor_messages"
)
PROMOTION_TARGET = "finance.advisor_messages"
SOURCE_COLLECTIONS = ["quant_data.volume_price", "quant_data.daily_limit_up"]

_CODE_RE = re.compile(r"(?<!\d)((?:\d{6})(?:\.(?:SH|SZ|BJ))?)(?!\d)")
_SH_PREFIXES = ("60", "68", "69", "90")
_SZ_PREFIXES = ("00", "30")
_BJ_PREFIXES = ("43", "82", "83", "87", "88", "89", "92")


def _sha1(text: str) -> str:
    return hashlib.sha1(text.encode("utf-8")).hexdigest()


def normalize_a_share_code(code: str) -> Optional[str]:
    """Return ``600519.SH`` style symbol when ``code`` is a valid A-share code."""
    raw = str(code or "").strip().upper()
    if "." in raw:
        base, suffix = raw.split(".", 1)
        if suffix in ("SH", "SZ", "BJ") and base.isdigit() and len(base) == 6:
            return f"{base}.{suffix}"
        return None
    if not (raw.isdigit() and len(raw) == 6):
        return None
    if raw.startswith(_SH_PREFIXES):
        return f"{raw}.SH"
    if raw.startswith(_SZ_PREFIXES):
        return f"{raw}.SZ"
    if raw.startswith(_BJ_PREFIXES):
        return f"{raw}.BJ"
    return None


def extract_symbols(text: str) -> List[str]:
    """Extract unique A-share symbols from free text, preserving first-seen order."""
    seen: List[str] = []
    for match in _CODE_RE.finditer(str(text or "")):
        symbol = normalize_a_share_code(match.group(1))
        if symbol and symbol not in seen:
            seen.append(symbol)
    return seen


def _utc_iso(value: Optional[datetime]) -> str:
    moment = value or datetime.now(timezone.utc)
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return moment.astimezone(timezone.utc).isoformat()


def _compact_evidence(evidence: Any, *, max_chars: int = 14000) -> Any:
    if evidence is None:
        return None
    try:
        encoded = json.dumps(evidence, ensure_ascii=False, default=str)
    except Exception:
        return None
    if len(encoded) <= max_chars:
        return evidence
    return {"_truncated": True, "_preview": encoded[:max_chars]}


def build_journal_record(
    *,
    raw_text: str,
    answer: str,
    received_at: Any = None,
    analyzed_at: Optional[datetime] = None,
    evidence: Any = None,
    evidence_status: Optional[str] = None,
    model: Optional[str] = None,
    symbols: Optional[Iterable[str]] = None,
) -> Dict[str, Any]:
    """Build the Mongo document for one advisor-message occurrence."""
    text = str(raw_text or "").strip()
    raw_hash = _sha1(text)
    analyzed_dt = analyzed_at or datetime.now(timezone.utc)
    if analyzed_dt.tzinfo is None:
        analyzed_dt = analyzed_dt.replace(tzinfo=timezone.utc)
    received_str = str(received_at) if received_at else _utc_iso(analyzed_dt)
    # Same message re-sent on the same Shanghai calendar day is one occurrence;
    # repeated forwarding on later days still counts separately.
    day_key = received_str[:10] or analyzed_dt.date().isoformat()
    doc_id = _sha1(f"{raw_hash}|{day_key}")
    extracted = extract_symbols(text)
    if symbols:
        for item in symbols:
            sym = normalize_a_share_code(str(item))
            if sym and sym not in extracted:
                extracted.append(sym)
    return {
        "_id": doc_id,
        "schema": SCHEMA_VERSION,
        "raw_hash": raw_hash,
        "raw_text": text[:2500],
        "received_at": received_str,
        "analyzed_at": _utc_iso(analyzed_dt),
        "symbols": extracted,
        "answer": str(answer or "")[:4000],
        "model": model,
        "evidence_status": evidence_status,
        "evidence": _compact_evidence(evidence),
        "returns": {},
        "scorecard_status": "pending",
        "scorecard_at": None,
    }


def _experiment_collection(client: Any, *, experiment_db: str, registry_db: str, expires_days: int):
    from stock_data_access.experiment import experiment_collection

    return experiment_collection(
        COLLECTION_NAME,
        owner=OWNER,
        purpose=PURPOSE,
        expires_at=datetime.now(timezone.utc) + timedelta(days=expires_days),
        hypothesis=(
            "Advisor messages, after evidence verification, contain a scoreable "
            "short-horizon signal (T+1/T+5/T+20) worth tracking before promotion."
        ),
        source_collections=SOURCE_COLLECTIONS,
        expected_docs=50,
        promotion_target=PROMOTION_TARGET,
        db=client[experiment_db],
        registry=client[registry_db]["experiment_registry"],
    )


def write_journal_record(
    client: Any,
    record: Dict[str, Any],
    *,
    experiment_db: str = "quant_experiment",
    registry_db: str = "finance",
    expires_days: int = DEFAULT_EXPIRES_DAYS,
) -> Dict[str, Any]:
    """Upsert one journal record into the registered experiment collection."""
    coll = _experiment_collection(
        client,
        experiment_db=experiment_db,
        registry_db=registry_db,
        expires_days=expires_days,
    )
    coll.replace_one({"_id": record["_id"]}, record, upsert=True)
    return {
        "collection": f"{experiment_db}.{COLLECTION_NAME}",
        "_id": record["_id"],
        "symbols": record.get("symbols") or [],
    }
