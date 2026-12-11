"""Supply chain dataset import: Excel / Stata -> ``supply_chain_*`` collections.

v1 source: the commercial "上市公司上下游、客户数据匹配（2001-2025年）"
workbook (``.xlsx``) or its Stata twin (``.dta``).  Later sources (巨潮年报)
write the same edge schema with a different ``src``, so downstream consumers
never need to branch on the vendor.

Design rules (see llm-wiki ``notes/supply-chain-schema-design.md``):

* one edge = one counterparty; the vendor's supplier x customer cartesian
  expansion is undone by grouping on ``(focus_code, year, side, name)``;
* ``cp_affil_codes`` holds the affiliate column only -- it must never be
  treated as the counterparty's own listing (that is the vendor's core bug);
* ``cp_entity_id`` stays null when unknown; nothing is guessed;
* raw names are preserved in ``cp_name_raw`` and never overwritten.

.. warning::
   ``n_disclosed`` in ``supply_chain_disclosure`` means **rows the vendor kept**,
   not rows the company disclosed.  The vendor silently truncates: for 000983
   FY2025 it kept 2 of 5 suppliers and 2 of 5 customers, dropping exactly the
   counterparties without an A-share code, while the filed annual report lists
   five on each side.  Treat coverage as a vendor property and measure it
   against the source document before using it as a disclosure variable.

Usage::

    python -m quant_data_engine.tasks.run_supply_chain_import --init-schema
    python -m quant_data_engine.tasks.run_supply_chain_import \
        --file /tmp/sc_import/data.xlsx --dry-run
    python -m quant_data_engine.tasks.run_supply_chain_import \
        --file /tmp/sc_import/data.xlsx --write
"""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import logging
import os
import re
import sys
from collections import Counter, defaultdict
from datetime import datetime, timezone
from itertools import groupby
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

import pandas as pd
from pymongo import MongoClient, UpdateOne

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")))

from quant_data_engine.config.settings import get_settings

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)

COLL_EDGE = "supply_chain_edge"
COLL_DISCLOSURE = "supply_chain_disclosure"
COLL_ENTITY = "supply_chain_entity"
COLL_BATCH = "supply_chain_import_batch"

RULES_VERSION = "sc-v1"

#: Canonical column names.  Keys are compared after stripping '-' / '－'
#: (xlsx writes ``供应商关联-股票代码`` while the dta twin drops the dash).
CANON_COLUMNS: Dict[str, str] = {
    "年份": "year",
    "股票代码": "focus_code",
    "公司简称": "focus_name",
    "行业": "industry",
    "行业代码": "industry_code",
    "省份": "province",
    "城市": "city",
    "区县": "district",
    "省份代码": "province_code",
    "城市代码": "city_code",
    "区县代码": "district_code",
    "上游供应商": "sup_name",
    "供应商关联股票代码": "sup_affil",
    "供应商股票代码": "sup_self",
    "供应商采购额_万元": "sup_amount",
    "供应商采购额占比_%": "sup_pct",
    "供应商采购额占比_": "sup_pct",  # dta twin drops the trailing %
    "下游客户": "cus_name",
    "客户关联股票代码": "cus_affil",
    "客户股票代码": "cus_self",
    "客户销售额_万元": "cus_amount",
    "客户销售额占比_%": "cus_pct",
    "客户销售额占比_": "cus_pct",  # dta twin drops the trailing %
}

#: side -> column bundle.
SIDES: Dict[str, Dict[str, str]] = {
    "sup": {
        "name": "sup_name",
        "affil": "sup_affil",
        "self": "sup_self",
        "amount": "sup_amount",
        "pct": "sup_pct",
    },
    "cus": {
        "name": "cus_name",
        "affil": "cus_affil",
        "self": "cus_self",
        "amount": "cus_amount",
        "pct": "cus_pct",
    },
}

CODE_SPLIT_RE = re.compile(r"[,;，；、]")
ORG_SUFFIXES = (
    "股份有限公司",
    "有限责任公司",
    "有限公司",
    "控股集团",
    "集团有限公司",
    "集团公司",
    "集团股份",
    "股份公司",
    "集团",
    "股份",
    "公司",
)
ANON_NAME_RE = re.compile(r"(客户|供应商)[一二三四五六七八九十百0-9]+$|第[一二三四五六七八九十]+名$")

#: The B-share prefixes are 6 digits too but are not joinable to the A-share
#: financial collections, so they land in ``cp_self_codes_ext`` instead.
B_SHARE_PREFIXES = ("200", "900")


# --------------------------------------------------------------------------- #
# helpers
# --------------------------------------------------------------------------- #


def _clean(value: Any) -> Optional[str]:
    if value is None:
        return None
    if isinstance(value, float) and pd.isna(value):
        return None
    if pd.isna(value):  # type: ignore[arg-type]
        return None
    text = str(value).strip()
    if not text or text.lower() in ("nan", "none", "null"):
        return None
    return text


def normalize_name(raw: Optional[str]) -> Optional[str]:
    """Normalise a disclosed name for matching; never used as a key."""
    if not raw:
        return None
    text = re.sub(r"[（(][^)）]*[)）]", "", raw)  # drop trailing scope notes
    text = re.sub(r"\s+", "", text)
    text = text.replace("（", "").replace("）", "")
    for suffix in ORG_SUFFIXES:
        if text.endswith(suffix) and len(text) > len(suffix) + 1:
            return text[: -len(suffix)]
    return text


def normalize_code(value: Any) -> Optional[str]:
    """Return a zero-padded 6-digit code, or None."""
    if value is None or pd.isna(value):  # type: ignore[arg-type]
        return None
    text = str(value).strip()
    if text.endswith(".0"):
        text = text[:-2]
    digits = "".join(ch for ch in text if ch.isdigit())
    if not digits or len(digits) > 6:
        return None
    return digits.zfill(6)


def is_a_share_code(code: str) -> bool:
    return len(code) == 6 and code.isdigit() and not code.startswith(B_SHARE_PREFIXES)


def split_codes(value: Any) -> List[str]:
    if value is None or pd.isna(value):  # type: ignore[arg-type]
        return []
    return [part.strip() for part in CODE_SPLIT_RE.split(str(value)) if part.strip()]


def _sorted_unique(items: Iterable[str]) -> List[str]:
    return sorted({item for item in items if item})


def _is_anonymous(name: str) -> bool:
    return bool(ANON_NAME_RE.search(name.replace(" ", "")))


def _canon_key(column: Any) -> Optional[str]:
    text = str(column).strip().replace("-", "").replace("－", "")
    return CANON_COLUMNS.get(text)


def _edge_id(src: str, focus: str, year: int, side: str, name: str) -> str:
    payload = f"{src}|{focus}|{year}|{side}|{name}"
    return hashlib.sha1(payload.encode("utf-8")).hexdigest()


# --------------------------------------------------------------------------- #
# loading
# --------------------------------------------------------------------------- #


def load_source(file_path: Optional[str]) -> Tuple[pd.DataFrame, str, str]:
    """Load the source file from *file_path* or stdin; return df, src, sha256."""
    if file_path:
        with open(file_path, "rb") as handle:
            payload = handle.read()
        suffix = os.path.splitext(file_path)[1].lower()
    else:
        payload = sys.stdin.buffer.read()
        suffix = ".xlsx"
    if not payload:
        raise SystemExit("empty input")

    digest = hashlib.sha256(payload).hexdigest()
    if suffix in (".dta", ".stata"):
        frame = pd.read_stata(io.BytesIO(payload))
        src = "eastmoney_dta"
    else:
        frame = pd.read_excel(io.BytesIO(payload), dtype=str)
        src = "eastmoney_xlsx"

    return canonicalize(frame), src, digest


def canonicalize(frame: pd.DataFrame) -> pd.DataFrame:
    """Rename vendor columns to canonical names and coerce dtypes."""
    rename: Dict[Any, str] = {}
    for column in frame.columns:
        canonical = _canon_key(column)
        if canonical:
            rename[column] = canonical
    frame = frame.rename(columns=rename)

    # Some columns are optional depending on the vendor export; materialise them
    # as NA so downstream code never branches on column presence.
    for canonical in set(CANON_COLUMNS.values()):
        if canonical not in frame.columns:
            frame[canonical] = pd.NA

    required = ["year", "focus_code", "sup_name", "cus_name"]
    missing = [name for name in required if name not in frame.columns]
    if missing:
        raise SystemExit(f"missing required columns after canonicalisation: {missing}")

    for column in frame.columns:
        if frame[column].dtype == object or str(frame[column].dtype) in ("str", "string"):
            frame[column] = frame[column].astype("string").str.strip()
            frame[column] = frame[column].replace(
                {"": pd.NA, "nan": pd.NA, "None": pd.NA, "null": pd.NA}
            )

    frame["year"] = pd.to_numeric(frame["year"], errors="coerce")
    frame = frame[frame["year"].notna()].copy()
    frame["year"] = frame["year"].astype(int)
    frame["focus_code"] = frame["focus_code"].map(normalize_code)
    frame = frame[frame["focus_code"].notna()].copy()

    for side in SIDES.values():
        for field in ("amount", "pct"):
            column = side[field]
            if column in frame.columns:
                frame[column] = pd.to_numeric(frame[column], errors="coerce")
            else:
                frame[column] = pd.NA

    return frame.reset_index(drop=True)


# --------------------------------------------------------------------------- #
# edge construction
# --------------------------------------------------------------------------- #


def build_edges(frame: pd.DataFrame, src: str) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    """Undo the cartesian expansion and emit one doc per counterparty."""
    edges: List[Dict[str, Any]] = []
    stats: Dict[str, Any] = {}

    for side, columns in SIDES.items():
        name_col = columns["name"]
        source_rows = frame[frame[name_col].notna()]
        groups = source_rows.groupby(["focus_code", "year", name_col], sort=False, dropna=False)

        conflicts = Counter()
        for (focus, year, name), sub in groups:
            affil_codes = _sorted_unique(
                code for value in sub[columns["affil"]].dropna() for code in split_codes(value)
            )
            self_codes = _sorted_unique(
                code for value in sub[columns["self"]].dropna() for code in split_codes(value)
            )

            amount_values = sorted({float(value) for value in sub[columns["amount"]].dropna()})
            pct_values = sorted({float(value) for value in sub[columns["pct"]].dropna()})
            if len(amount_values) > 1:
                conflicts["amount_conflict"] += 1
            if len(pct_values) > 1:
                conflicts["pct_conflict"] += 1

            self_a = [code for code in self_codes if is_a_share_code(code)]
            self_ext = [code for code in self_codes if not is_a_share_code(code)]
            affil_a = [code for code in affil_codes if is_a_share_code(code)]

            is_self_loop = focus in affil_a or focus in self_a
            if self_a and affil_a:
                rel_type = "BOTH"
            elif self_a:
                rel_type = "DIRECT"
            elif affil_a and focus in affil_a:
                rel_type = "SELF_LOOP"
            elif affil_a:
                rel_type = "PARENT"
            else:
                rel_type = "UNMAPPED"

            edges.append(
                {
                    "_id": _edge_id(src, focus, int(year), side, str(name)),
                    "src": src,
                    "src_batch": None,
                    "src_doc": None,
                    "focus_code": focus,
                    "year": int(year),
                    "side": side,
                    "cp_name_raw": str(name),
                    "cp_name_norm": normalize_name(str(name)),
                    "cp_entity_id": None,
                    "cp_entity_method": None,
                    "cp_entity_conf": None,
                    "cp_self_codes": self_a,
                    "cp_self_codes_ext": self_ext,
                    "cp_affil_codes": affil_a,
                    "rel_type": rel_type,
                    "is_self_loop": is_self_loop,
                    "rank": None,
                    "amount_wan": amount_values[0] if amount_values else None,
                    "pct": pct_values[0] if pct_values else None,
                    "is_related_party": None,
                    "quality_flags": [],
                    "n_source_rows": int(len(sub)),
                }
            )

        stats[side] = {
            "rows_with_name": int(len(source_rows)),
            "edges": len([edge for edge in edges if edge["side"] == side]),
            "inflation": round(len(source_rows) / max(1, len([e for e in edges if e["side"] == side])), 3),
            "conflicts": dict(conflicts),
        }

    edges = _assign_ranks(edges)
    edges = _flag_group_quality(edges)
    return edges, stats


def _assign_ranks(edges: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Rank by amount within (focus, year, side).  Vendor data has no rank,
    so every assigned rank is flagged ``inferred_rank``."""
    buckets: Dict[Tuple[str, int, str], List[Dict[str, Any]]] = defaultdict(list)
    for edge in edges:
        buckets[(edge["focus_code"], edge["year"], edge["side"])].append(edge)

    for bucket in buckets.values():
        ranked = sorted(
            (edge for edge in bucket if edge["amount_wan"] is not None),
            key=lambda edge: -edge["amount_wan"],
        )
        for position, edge in enumerate(ranked, start=1):
            edge["rank"] = position
            edge["quality_flags"].append("inferred_rank")
    return edges


def _flag_group_quality(edges: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    buckets: Dict[Tuple[str, int, str], List[Dict[str, Any]]] = defaultdict(list)
    for edge in edges:
        buckets[(edge["focus_code"], edge["year"], edge["side"])].append(edge)

    for bucket in buckets.values():
        pct_sum = sum(edge["pct"] for edge in bucket if edge["pct"] is not None)
        if pct_sum > 100.5:
            for edge in bucket:
                edge["quality_flags"].append("pct_overflow")
                edge["group_pct_sum"] = round(pct_sum, 4)

        implied = [
            edge["amount_wan"] / edge["pct"] * 100
            for edge in bucket
            if edge["amount_wan"] and edge["pct"] and edge["pct"] > 0
        ]
        if len(implied) >= 2:
            span = max(implied) / min(implied)
            if span > 2.0:
                for edge in bucket:
                    edge["quality_flags"].append("amount_pct_mismatch")
                    edge["implied_denominator_span"] = round(span, 3)
        if any(edge["year"] <= 2013 for edge in bucket) and bucket[0]["side"] == "cus":
            for edge in bucket:
                edge["quality_flags"].append("cus_pre2014_regime")
    return edges


# --------------------------------------------------------------------------- #
# disclosure coverage
# --------------------------------------------------------------------------- #


def build_disclosure(edges: List[Dict[str, Any]], src: str) -> List[Dict[str, Any]]:
    buckets: Dict[Tuple[str, int, str], List[Dict[str, Any]]] = defaultdict(list)
    for edge in edges:
        buckets[(edge["focus_code"], edge["year"], edge["side"])].append(edge)

    docs: List[Dict[str, Any]] = []
    for (focus, year, side), bucket in buckets.items():
        doc = {
            "_id": f"{focus}|{year}|{side}",
            "focus_code": focus,
            "year": year,
            "side": side,
            "n_disclosed": len(bucket),
            "n_with_amount": sum(1 for edge in bucket if edge["amount_wan"] is not None),
            "n_with_name": sum(1 for edge in bucket if not _is_anonymous(edge["cp_name_raw"])),
            "pct_sum": round(sum(edge["pct"] for edge in bucket if edge["pct"] is not None), 4),
            #: 年报原文口径；vendor 表只能对已披露部分求和，不能冒充 CR5
            "top_total_amount": None,
            "top_total_pct": None,
            "related_party_pct": None,
            "cus_regime": ("pre2014" if year <= 2013 else "post2014") if side == "cus" else None,
            "src": src,
        }
        docs.append(doc)
    return docs


# --------------------------------------------------------------------------- #
# entity seeds
# --------------------------------------------------------------------------- #


def build_entities(
    frame: pd.DataFrame, edges: List[Dict[str, Any]], src: str
) -> Tuple[List[Dict[str, Any]], Dict[str, int]]:
    """Seed the entity layer with listed focus firms and listed counterparties.

    Unresolved (name-only) counterparties are *counted*, not written -- the
    entity layer is built in a later pass with USCC resolution.
    """
    entities: Dict[str, Dict[str, Any]] = {}

    def ensure(code: str) -> Dict[str, Any]:
        entity = entities.get(code)
        if entity is None:
            entity = {
                "_id": f"LISTED:{code}",
                "kind": "listed",
                "status": "listed_only",
                "listed_codes": [{"code": code, "exchange": None, "valid_from": None, "valid_to": None}],
                "names": {},
                "attr_runs": [],
                "sources": set(),
            }
            entities[code] = entity
        return entity

    def add_name(code: str, raw: str, norm: Optional[str], year: int, source: str, primary: bool) -> None:
        entity = ensure(code)
        entity["sources"].add(source)
        key = norm or raw
        entry = entity["names"].get(key)
        if entry is None:
            entity["names"][key] = {
                "raw": raw,
                "norm": norm,
                "year_first": year,
                "year_last": year,
                "sources": {source},
                "is_primary": primary,
            }
        else:
            entry["year_first"] = min(entry["year_first"], year)
            entry["year_last"] = max(entry["year_last"], year)
            entry["sources"].add(source)
            entry["is_primary"] = entry["is_primary"] or primary

    # 1) focus firms + their names/attributes, compressed into year runs
    if "focus_name" in frame.columns:
        focus_rows = frame.dropna(subset=["focus_name"])[
            ["focus_code", "focus_name", "year", "industry", "industry_code",
             "province", "city", "district", "province_code", "city_code", "district_code"]
        ].drop_duplicates(["focus_code", "year"])
        for row in focus_rows.itertuples(index=False):
            add_name(row.focus_code, row.focus_name, normalize_name(row.focus_name),
                     int(row.year), src, primary=True)

        attr_columns = ["industry", "industry_code", "province", "city", "district",
                        "province_code", "city_code", "district_code"]
        for code, rows in focus_rows.sort_values("year").groupby("focus_code"):
            runs: List[Dict[str, Any]] = []
            for _, group_rows in groupby(
                rows.itertuples(index=False),
                key=lambda row: tuple(_clean(getattr(row, column)) for column in attr_columns),
            ):
                members = list(group_rows)
                values = dict(zip(attr_columns, [_clean(getattr(members[0], column)) for column in attr_columns]))
                runs.append({"year_from": int(members[0].year), "year_to": int(members[-1].year), **values})
            entities[code]["attr_runs"] = runs

    # 2) counterparty names that carry their own A-share listing
    for edge in edges:
        for code in edge["cp_self_codes"]:
            add_name(code, edge["cp_name_raw"], edge["cp_name_norm"], edge["year"], src, primary=False)
            edge["cp_entity_id"] = f"LISTED:{code}"
            edge["cp_entity_method"] = "listed_code"
            edge["cp_entity_conf"] = 1.0

    # 3) pending entities (not written in v1)
    pending = set()
    for edge in edges:
        if edge["cp_entity_id"] is None and edge["cp_name_norm"]:
            pending.add(edge["cp_name_norm"])

    docs: List[Dict[str, Any]] = []
    for entity in entities.values():
        for name_entry in entity["names"].values():
            name_entry["sources"] = sorted(name_entry["sources"])
        entity["names"] = list(entity["names"].values())
        entity["sources"] = sorted(entity["sources"])
        docs.append(entity)

    counts = {
        "entities": len(docs),
        "names": sum(len(entity["names"]) for entity in docs),
        "pending_names": len(pending),
        "attr_runs": sum(len(entity["attr_runs"]) for entity in docs),
    }
    return docs, counts


# --------------------------------------------------------------------------- #
# schema + persistence
# --------------------------------------------------------------------------- #


def init_schema(db: Any) -> Dict[str, List[str]]:
    """Create collections and indexes.  Safe to re-run."""
    created: Dict[str, List[str]] = {}

    edge_indexes = [
        ("uq_src_focus_year_side_name",
         [("src", 1), ("focus_code", 1), ("year", 1), ("side", 1), ("cp_name_raw", 1)], True),
        ("q_focus_year_side", [("focus_code", 1), ("year", 1), ("side", 1)], False),
        ("q_reverse_self", [("cp_self_codes", 1), ("year", 1)], False),
        ("q_entity_year", [("cp_entity_id", 1), ("year", 1)], False),
        ("q_affil", [("cp_affil_codes", 1)], False),
        ("q_year_side", [("year", 1), ("side", 1)], False),
    ]
    for name, keys, unique in edge_indexes:
        db[COLL_EDGE].create_index(keys, name=name, unique=unique)
    created[COLL_EDGE] = [name for name, _, _ in edge_indexes]

    db[COLL_DISCLOSURE].create_index(
        [("focus_code", 1), ("year", 1), ("side", 1)],
        name="uq_focus_year_side", unique=True,
    )
    db[COLL_DISCLOSURE].create_index([("year", 1), ("side", 1)], name="q_year_side")
    created[COLL_DISCLOSURE] = ["uq_focus_year_side", "q_year_side"]

    # uscc is only indexed when it is a real string: a sparse index still
    # rejects a second `null`, and every unresolved entity omits the field.
    existing = db[COLL_ENTITY].index_information()
    if "uq_uscc" in existing and "partialFilterExpression" not in existing["uq_uscc"]:
        logger.info("dropping legacy uq_uscc index and recreating as partial")
        db[COLL_ENTITY].drop_index("uq_uscc")
    db[COLL_ENTITY].create_index(
        [("uscc", 1)],
        name="uq_uscc",
        unique=True,
        partialFilterExpression={"uscc": {"$type": "string"}},
    )
    db[COLL_ENTITY].create_index([("names.norm", 1)], name="q_name_norm")
    db[COLL_ENTITY].create_index([("listed_codes.code", 1)], name="q_listed_code")
    created[COLL_ENTITY] = ["uq_uscc", "q_name_norm", "q_listed_code"]

    created[COLL_BATCH] = ["_id (implicit)"]
    return created


def assert_bson_encodable(docs: Sequence[Dict[str, Any]], label: str) -> None:
    """Fail fast in dry-run if a doc holds a type PyMongo cannot store."""
    from bson import BSON

    for doc in docs[:3]:
        try:
            BSON.encode(doc)
        except Exception as exc:  # pragma: no cover - defensive
            raise SystemExit(f"{label}: doc {doc.get('_id')} is not BSON encodable: {exc}") from exc
    if len(docs) > 3:
        try:
            BSON.encode(docs[-1])
        except Exception as exc:  # pragma: no cover - defensive
            raise SystemExit(f"{label}: doc {docs[-1].get('_id')} is not BSON encodable: {exc}") from exc


def write_docs(coll: Any, docs: Sequence[Dict[str, Any]], batch_size: int = 1000) -> int:
    written = 0
    for start in range(0, len(docs), batch_size):
        chunk = docs[start:start + batch_size]
        # The filter already carries _id; $set must not touch the immutable field.
        operations = [
            UpdateOne({"_id": doc["_id"]}, {"$set": {k: v for k, v in doc.items() if k != "_id"}},
                      upsert=True)
            for doc in chunk
        ]
        coll.bulk_write(operations, ordered=False)
        written += len(chunk)
        logger.info("upserted %s/%s into %s", written, len(docs), coll.name)
    return written


# --------------------------------------------------------------------------- #
# quality report
# --------------------------------------------------------------------------- #


def group_diagnostics(edges: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Group-level view of the two quality flags, so a per-edge count never
    hides how many firm-year-side buckets are actually affected."""
    result: Dict[str, Any] = {}
    for side in SIDES:
        buckets: Dict[Tuple[str, int], List[Dict[str, Any]]] = defaultdict(list)
        for edge in edges:
            if edge["side"] == side:
                buckets[(edge["focus_code"], edge["year"])].append(edge)

        overflow, mismatch = [], []
        for (focus, year), bucket in buckets.items():
            pct_sum = sum(edge["pct"] for edge in bucket if edge["pct"] is not None)
            if pct_sum > 100.5:
                overflow.append(
                    {"focus": focus, "year": year, "n": len(bucket), "pct_sum": round(pct_sum, 2)}
                )

            implied = [
                edge["amount_wan"] / edge["pct"] * 100
                for edge in bucket
                if edge["amount_wan"] and edge["pct"] and edge["pct"] > 0
            ]
            if len(implied) >= 2:
                span = max(implied) / min(implied)
                if span > 2.0:
                    sample = sorted(
                        (
                            {"name": edge["cp_name_raw"], "amount": edge["amount_wan"], "pct": edge["pct"]}
                            for edge in bucket
                            if edge["amount_wan"] and edge["pct"] and edge["pct"] > 0
                        ),
                        key=lambda item: -item["amount"],
                    )[:4]
                    mismatch.append(
                        {"focus": focus, "year": year, "n": len(bucket),
                         "span": round(span, 2), "members": sample}
                    )

        result[side] = {
            "firm_year_groups": len(buckets),
            "overflow_groups": len(overflow),
            "overflow_edges": sum(item["n"] for item in overflow),
            "overflow_top": sorted(overflow, key=lambda item: -item["pct_sum"])[:5],
            "mismatch_groups": len(mismatch),
            "mismatch_edges": sum(item["n"] for item in mismatch),
            "mismatch_top": sorted(mismatch, key=lambda item: -item["span"])[:5],
        }
    return result


def quality_report(
    frame: pd.DataFrame,
    edges: List[Dict[str, Any]],
    disclosure: List[Dict[str, Any]],
    entity_counts: Dict[str, int],
    src: str,
) -> Dict[str, Any]:
    report: Dict[str, Any] = {"source": src, "rules_version": RULES_VERSION}
    report["rows_in"] = int(len(frame))
    report["year_range"] = [int(frame["year"].min()), int(frame["year"].max())]

    for side in SIDES:
        side_edges = [edge for edge in edges if edge["side"] == side]
        rel = Counter(edge["rel_type"] for edge in side_edges)
        flags = Counter(flag for edge in side_edges for flag in edge["quality_flags"])
        per_firm_year = Counter(
            (edge["focus_code"], edge["year"]) for edge in side_edges
        )
        sizes = sorted(per_firm_year.values())
        row = {
            "edges": len(side_edges),
            "with_amount": sum(1 for edge in side_edges if edge["amount_wan"] is not None),
            "with_pct": sum(1 for edge in side_edges if edge["pct"] is not None),
            "firm_year_side": len(per_firm_year),
            "per_group_median": sizes[len(sizes) // 2] if sizes else 0,
            "per_group_mean": round(sum(sizes) / len(sizes), 3) if sizes else 0,
            "per_group_max": max(sizes) if sizes else 0,
            "rel_type": dict(rel),
            "self_loop_rate": round(sum(1 for e in side_edges if e["is_self_loop"]) / max(1, len(side_edges)) * 100, 2),
            "quality_flags": dict(flags),
        }
        if side == "cus":
            row["coverage_by_year_tail"] = {
                str(year): count
                for year, count in sorted(
                    Counter(edge["year"] for edge in side_edges).items()
                )[-6:]
            }
            row["coverage_2013"] = sum(1 for e in side_edges if e["year"] == 2013)
            row["coverage_2014"] = sum(1 for e in side_edges if e["year"] == 2014)
        report[side] = row

    ids = [edge["_id"] for edge in edges]
    report["invariants"] = {
        "focus_code_not_6digit": sum(1 for edge in edges if len(edge["focus_code"]) != 6),
        "cp_name_raw_empty": sum(1 for edge in edges if not edge["cp_name_raw"]),
        "rel_type_empty": sum(1 for edge in edges if not edge["rel_type"]),
        "duplicate_ids": len(ids) - len(set(ids)),
        "affil_equals_self": sum(
            1 for edge in edges if set(edge["cp_affil_codes"]) & set(edge["cp_self_codes"])
        ),
    }
    report["disclosure_docs"] = len(disclosure)
    report["entity_counts"] = entity_counts
    report["group_diagnostics"] = group_diagnostics(edges)
    report["expected_reference"] = {
        "sup_edges": 7385,
        "cus_edges": 14037,
        "note": "2026-12-11 baseline for the 2001-2025 vendor workbook",
    }
    report["edge_delta_vs_reference"] = {
        "sup": report["sup"]["edges"] - 7385,
        "cus": report["cus"]["edges"] - 14037,
    }
    return report


# --------------------------------------------------------------------------- #
# entrypoint
# --------------------------------------------------------------------------- #


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--file", help="source .xlsx/.dta path (default: read stdin)")
    parser.add_argument("--init-schema", action="store_true", help="create collections and indexes, then exit")
    parser.add_argument("--write", action="store_true", help="write to MongoDB (default: dry-run)")
    parser.add_argument("--dry-run", action="store_true", help="explicit dry-run (default)")
    parser.add_argument("--report", help="write the quality report as JSON to this path")
    args = parser.parse_args()

    settings = get_settings()

    if args.init_schema:
        client = MongoClient(settings.mongo_uri, serverSelectionTimeoutMS=5000)
        db = client[settings.data_db]
        created = init_schema(db)
        logger.info("schema initialised in %s", settings.data_db)
        print(json.dumps({"db": settings.data_db, "indexes": created}, ensure_ascii=False, indent=2))
        return 0

    frame, src, digest = load_source(args.file)
    logger.info("loaded %s rows from %s (%s)", len(frame), src, digest[:12])

    edges, edge_stats = build_edges(frame, src)
    logger.info("built %s edges from %s rows", len(edges), len(frame))

    disclosure = build_disclosure(edges, src)
    entities, entity_counts = build_entities(frame, edges, src)

    assert_bson_encodable(edges, COLL_EDGE)
    assert_bson_encodable(disclosure, COLL_DISCLOSURE)
    assert_bson_encodable(entities, COLL_ENTITY)

    report = quality_report(frame, edges, disclosure, entity_counts, src)
    report["edge_stats"] = edge_stats
    report["parse"] = {
        "file_sha256": digest,
        "rows_after_canonicalisation": int(len(frame)),
        "dropped_no_year_or_code": "rows are dropped before edge building",
    }
    print(json.dumps(report, ensure_ascii=False, indent=2))

    if args.report:
        with open(args.report, "w", encoding="utf-8") as handle:
            json.dump(report, handle, ensure_ascii=False, indent=2)
        logger.info("report written to %s", args.report)

    if not args.write:
        logger.info("dry-run: nothing written (use --write to persist)")
        return 0

    client = MongoClient(settings.mongo_uri, serverSelectionTimeoutMS=5000)
    db = client[settings.data_db]
    init_schema(db)  # idempotent; guarantees the unique index before bulk upsert

    batch_id = f"{src}|{digest[:12]}|{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"
    for edge in edges:
        edge["src_batch"] = batch_id
    if entity_counts["pending_names"]:
        logger.warning(
            "%s counterparty names remain unresolved; entity ids left null by design",
            entity_counts["pending_names"],
        )

    written = {
        COLL_EDGE: write_docs(db[COLL_EDGE], edges),
        COLL_DISCLOSURE: write_docs(db[COLL_DISCLOSURE], disclosure),
        COLL_ENTITY: write_docs(db[COLL_ENTITY], entities),
    }
    db[COLL_BATCH].insert_one(
        {
            "_id": batch_id,
            "source": src,
            "file_sha256": digest,
            "rows_in": int(len(frame)),
            "edges_out": len(edges),
            "disclosure_docs": len(disclosure),
            "entity_docs": len(entities),
            "pending_names": entity_counts["pending_names"],
            "rules_version": RULES_VERSION,
            "stats": edge_stats,
            "finished_at": datetime.now(timezone.utc),
        }
    )
    logger.info("import complete: %s", written)
    return 0


if __name__ == "__main__":
    sys.exit(main())
