"""Entity extraction for related-news matching.

The v1 matcher is deliberately lightweight: a curated YAML dictionary is the
source of truth, with jieba used as a tokenizer/POS supplement when available.
The gate is canonical-entity overlap, not generic token overlap, so a headline
sharing only "2026"/"举行"/"工艺" cannot attach to an event.
"""

from __future__ import annotations

import logging
import os
import re
import unicodedata
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

import yaml

logger = logging.getLogger(__name__)

try:  # optional: the dictionary-only path still works without jieba
    import jieba  # type: ignore
    import jieba.posseg as pseg  # type: ignore
except Exception:  # pragma: no cover - depends on runtime image
    jieba = None
    pseg = None

DICT_ENV_VAR = "RELATED_NEWS_ENTITY_DICT"
_DEFAULT_DICT = Path(__file__).resolve().parent / "config" / "entity_aliases.yaml"
_LATIN_RE = re.compile(r"[a-z0-9]")
_SPACE_UNIT_RE = re.compile(r"(\d)\s+(nm|um)")
_WS_RE = re.compile(r"\s+")


@dataclass(frozen=True)
class EntitySpec:
    canonical: str
    type: str
    weight: int
    aliases: Tuple[str, ...]
    aliases_norm: Tuple[str, ...]


@dataclass(frozen=True)
class EntityHit:
    canonical: str
    type: str
    weight: int
    alias: str


@dataclass(frozen=True)
class EntityDictionary:
    specs: Tuple[EntitySpec, ...]
    alias_index: Mapping[str, EntitySpec]


def normalize_text(text: str) -> str:
    """Normalize Chinese/English surface forms before dictionary matching."""
    s = unicodedata.normalize("NFKC", str(text or "")).lower()
    s = s.replace("纳米", "nm").replace("微米", "um").replace("μ", "u")
    s = _SPACE_UNIT_RE.sub(r"\1\2", s)
    s = _WS_RE.sub(" ", s).strip()
    return s


def _is_latin_alias(alias: str) -> bool:
    return bool(_LATIN_RE.search(alias))


def _alias_in_text(text: str, alias: str) -> bool:
    if not alias:
        return False
    if _is_latin_alias(alias):
        # Word-boundary guard so "a14" does not match "a140", while Chinese
        # characters adjacent to the Latin alias are allowed.
        pattern = r"(?<![a-z0-9])" + re.escape(alias) + r"(?![a-z0-9])"
        return re.search(pattern, text) is not None
    return alias in text


def _load_dictionary(path: Path) -> EntityDictionary:
    if not path.exists():
        logger.warning("related-news entity dictionary not found: %s", path)
        return EntityDictionary(specs=(), alias_index={})

    payload = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    specs: List[EntitySpec] = []
    alias_index: Dict[str, EntitySpec] = {}
    for row in payload.get("entities") or []:
        canonical = str(row.get("canonical") or "").strip()
        if not canonical:
            continue
        entity_type = str(row.get("type") or "entity")
        weight = int(row.get("weight") or 4)
        raw_aliases = [str(item).strip() for item in (row.get("aliases") or []) if str(item).strip()]
        if canonical and "_" not in canonical:
            raw_aliases.append(canonical)
        normalized = sorted(
            {normalize_text(alias) for alias in raw_aliases if normalize_text(alias)},
            key=len,
            reverse=True,
        )
        spec = EntitySpec(
            canonical=canonical,
            type=entity_type,
            weight=weight,
            aliases=tuple(raw_aliases),
            aliases_norm=tuple(normalized),
        )
        specs.append(spec)
        for alias in normalized:
            alias_index[alias] = spec

    logger.info("related-news entity dictionary loaded: entities=%d aliases=%d", len(specs), len(alias_index))
    return EntityDictionary(specs=tuple(specs), alias_index=alias_index)


_DICT_CACHE: Dict[Tuple[str, float], EntityDictionary] = {}


def load_entity_dictionary(path: Optional[str | Path] = None) -> EntityDictionary:
    """Load the YAML dictionary; env override wins over the packaged copy."""
    explicit = path or os.getenv(DICT_ENV_VAR, "").strip()
    selected = Path(explicit) if explicit else _DEFAULT_DICT
    try:
        mtime = selected.stat().st_mtime
    except OSError:
        mtime = 0.0
    key = (str(selected), mtime)
    if key not in _DICT_CACHE:
        _DICT_CACHE.clear()
        _DICT_CACHE[key] = _load_dictionary(selected)
    return _DICT_CACHE[key]


def _add_hit(hits: Dict[str, EntityHit], hit: EntityHit) -> None:
    current = hits.get(hit.canonical)
    if current is None or hit.weight > current.weight:
        hits[hit.canonical] = hit


def extract_entities(
    text: str,
    dictionary: Optional[EntityDictionary] = None,
) -> List[EntityHit]:
    """Extract canonical entities from a title.

    Dictionary matching is longest-first and authoritative.  jieba POS is only
    a supplement: it never invents entities that are absent from the dictionary.
    """
    norm = normalize_text(text)
    if not norm:
        return []
    dict_obj = dictionary or load_entity_dictionary()
    hits: Dict[str, EntityHit] = {}

    for spec in dict_obj.specs:
        for alias in spec.aliases_norm:
            if _alias_in_text(norm, alias):
                _add_hit(
                    hits,
                    EntityHit(
                        canonical=spec.canonical,
                        type=spec.type,
                        weight=spec.weight,
                        alias=alias,
                    ),
                )
                break

    if pseg is not None:
        try:
            for word, _flag in pseg.cut(norm):
                spec = dict_obj.alias_index.get(word)
                if spec is not None:
                    _add_hit(
                        hits,
                        EntityHit(
                            canonical=spec.canonical,
                            type=spec.type,
                            weight=spec.weight,
                            alias=word,
                        ),
                    )
        except Exception as exc:  # pragma: no cover - jieba runtime variance
            logger.debug("jieba tokenization failed: %s", exc)

    for ticker in re.findall(r"\b\d{6}\.(?:sh|sz|bj)\b", norm):
        canonical = ticker.split(".")[0].upper()
        _add_hit(
            hits,
            EntityHit(canonical=canonical, type="ticker", weight=4, alias=ticker),
        )

    return list(hits.values())


def event_entities(
    event: Mapping[str, Any],
    dictionary: Optional[EntityDictionary] = None,
) -> List[EntityHit]:
    """Entities from the event title plus explicit symbol / metric_code."""
    hits = extract_entities(str(event.get("title") or ""), dictionary)
    by_canonical: Dict[str, EntityHit] = {hit.canonical: hit for hit in hits}

    symbol = str(event.get("symbol") or "").strip()
    if symbol:
        canonical = symbol.split(".")[0].upper()
        _add_hit(
            by_canonical,
            EntityHit(canonical=canonical, type="ticker", weight=4, alias=symbol),
        )

    metric_code = str(event.get("metric_code") or "").strip().upper()
    if metric_code:
        for hit in extract_entities(metric_code, dictionary):
            _add_hit(by_canonical, hit)
        _add_hit(
            by_canonical,
            EntityHit(canonical=metric_code, type="metric", weight=4, alias=metric_code),
        )
    return list(by_canonical.values())


def _news_titles(item: Mapping[str, Any]) -> List[str]:
    return [
        str(item.get(key) or "")
        for key in ("title", "title_zh", "title_original")
        if str(item.get(key) or "").strip()
    ]


def rank_news_by_entities(
    pool: Sequence[Mapping[str, Any]],
    event: Mapping[str, Any],
    limit: int,
    dictionary: Optional[EntityDictionary] = None,
) -> Optional[List[Dict[str, Any]]]:
    """Rank news by canonical-entity overlap.

    Returns ``None`` when the event has no entities, telling the caller to fall
    back to the keyword matcher (e.g. "美国政府拨款到期日").
    """
    event_hits = event_entities(event, dictionary)
    if not event_hits:
        return None
    if not any(hit.weight >= 4 for hit in event_hits):
        # Theme-only event: keep the keyword matcher's fallback.
        return None
    event_weights = {hit.canonical: hit.weight for hit in event_hits}

    scored: List[Tuple[int, Dict[str, Any]]] = []
    for item in pool:
        if not item.get("title"):
            continue
        news_canonicals = set()
        for title in _news_titles(item):
            news_canonicals.update(hit.canonical for hit in extract_entities(title, dictionary))
        overlap = set(event_weights) & news_canonicals
        if not overlap:
            continue
        score = sum(event_weights[canonical] for canonical in overlap)
        if score < 4:  # a single weight-3 theme is not enough
            continue
        scored.append((score, dict(item)))

    scored.sort(key=lambda pair: pair[0], reverse=True)
    return [item for _, item in scored[:limit]]


__all__ = [
    "DICT_ENV_VAR",
    "EntityDictionary",
    "EntityHit",
    "EntitySpec",
    "event_entities",
    "extract_entities",
    "load_entity_dictionary",
    "normalize_text",
    "rank_news_by_entities",
]
