"""
国际新闻同步任务 — 抓取 BBC/CNBC RSS 并缓存到 MongoDB

此任务在 overseas 模式（有代理机器）上运行，将国际新闻预取并存入
international_news_cache 集合，使运行在国内云服务器的 quantAnalyzer
可以直接从 DB 读取，无需直接访问境外 RSS 源。

集合结构:
  {
    "_id": ObjectId,
    "fetched_at": datetime (UTC),
    "categories": {
      "地缘政治": [{"title": ..., "source": ..., "published": ...}],
      "大宗商品": [...],
      ...
    },
    "total": int
  }

TTL: 文档在 fetched_at + 48h 后自动过期。

Usage:
    # Single fetch
    python -m quant_data_engine.tasks.run_international_news_sync

    # Loop mode (runs every 30 minutes)
    python -m quant_data_engine.tasks.run_international_news_sync --loop --interval 1800
"""
from __future__ import annotations

import argparse
import logging
import sys
import time
import re
import json
import os
from datetime import datetime, timezone, timedelta
from typing import Dict, List
from urllib.parse import quote
from urllib.request import urlopen

from pymongo import MongoClient

from quant_data_engine import get_settings
from quant_data_engine.market_events.news_store import (
    get_news_collection,
    upsert_news_articles,
)
from quant_data_engine.utils.ingestion_job import record_ingestion_run
from quant_data_engine.utils.overseas_proxy import enable_overseas_proxy

logger = logging.getLogger(__name__)

# ── RSS Feeds (same as InternationalNewsService in quantAnalyzer) ──────────
RSS_FEEDS = [
    {"url": "https://feeds.bbci.co.uk/news/world/rss.xml",    "name": "BBC World"},
    {"url": "https://feeds.bbci.co.uk/news/business/rss.xml", "name": "BBC Business"},
    {"url": "https://www.cnbc.com/id/100003114/device/rss/rss.html", "name": "CNBC"},
    {"url": "https://finance.yahoo.com/rss/topstories",        "name": "Yahoo Finance"},
]

CATEGORIES = {
    "地缘政治": [
        "war", "strike", "attack", "invasion", "sanction", "military",
        "missile", "conflict", "tension", "iran", "israel", "ukraine",
        "russia", "taiwan", "china", "tariff", "trade war", "nato",
        "hormuz", "strait", "blockade", "shipping", "freight",
    ],
    "大宗商品": [
        "oil", "crude", "opec", "gold", "silver", "copper", "iron ore",
        "natural gas", "lng", "commodity", "supply", "wti", "brent",
    ],
    "央行/利率": [
        "fed", "federal reserve", "rate hike", "rate cut", "interest rate",
        "inflation", "cpi", "fomc", "powell", "ecb", "boe", "boj",
        "monetary policy", "quantitative",
    ],
    "科技/AI": [
        "nvidia", "ai", "artificial intelligence", "chip", "semiconductor",
        "apple", "microsoft", "google", "meta", "amazon", "tesla",
        "optical", "optics", "lumentum", "coherent", "cpo",
    ],
    "全球经济": [
        "recession", "gdp", "unemployment", "job", "economy", "growth",
        "imf", "world bank", "dollar", "yuan", "rmb", "debt", "default",
    ],
}
PRIORITY_KEYWORDS = [
    "hormuz", "strait", "blockade", "shipping", "freight",
    "iran", "israel", "war", "sanction",
    "oil", "crude", "gold",
    "lumentum", "coherent", "optical", "optics", "cpo",
]
CATEGORY_LIMIT = 5
OTHER_LIMIT = 6

COLLECTION_NAME = "international_news_cache"
TTL_HOURS = 48

# Google Translate has no domain context and renders "agent(s)" in AI
# headlines as 特工/代理. Normalize those terms when the source headline is
# about AI agents; leave unrelated uses (e.g. immigration agent) untouched.
_AI_AGENT_SOURCE_RE = re.compile(r"\b(?:agents?|agentic)\b", re.IGNORECASE)
_AI_CONTEXT_RE = re.compile(
    r"\b(?:ai|artificial intelligence|agentic|openai|anthropic|llm|chatbots?)\b",
    re.IGNORECASE,
)


def _postprocess_translation(source: str, translated: str) -> str:
    """Apply source-aware terminology fixes to a machine translation."""
    if not translated:
        return translated
    if not (_AI_AGENT_SOURCE_RE.search(source) and _AI_CONTEXT_RE.search(source)):
        return translated
    text = translated
    for phrase in ("人工智能特工", "人工智能代理", "人工智能智能体",
                   "AI特工", "AI代理"):
        text = text.replace(phrase, "AI 智能体")
    text = re.sub(r"(?<=[一-鿿])(?=AI 智能体)", " ", text)
    text = text.replace("特工", "智能体")
    text = re.sub(r"代理(?!服务器)", "智能体", text)
    return text


class HeadlineTranslator:
    """
    Lightweight headline translator for cache enrichment.

    Design goals:
    - Never break sync flow on translation failures.
    - Cache in-memory per run to avoid duplicate calls.
    - Keep optional via environment toggle.
    """

    def __init__(self):
        enabled = os.getenv("INTL_NEWS_TRANSLATE_ENABLED", "1").strip().lower()
        self.enabled = enabled not in {"0", "false", "no", "off"}
        self.target_lang = os.getenv("INTL_NEWS_TRANSLATE_TARGET", "zh-CN").strip() or "zh-CN"
        self._cache: Dict[str, str] = {}

    @staticmethod
    def _contains_cjk(text: str) -> bool:
        return any("\u4e00" <= ch <= "\u9fff" for ch in text)

    def _translate_google_free(self, text: str) -> str:
        # Public endpoint without API key. Keep it best-effort only.
        q = quote(text)
        url = (
            "https://translate.googleapis.com/translate_a/single"
            f"?client=gtx&sl=auto&tl={quote(self.target_lang)}&dt=t&q={q}"
        )
        with urlopen(url, timeout=4) as resp:
            raw = resp.read().decode("utf-8", errors="ignore")
        data = json.loads(raw)
        if not isinstance(data, list) or not data or not isinstance(data[0], list):
            return ""
        parts = []
        for seg in data[0]:
            if isinstance(seg, list) and seg and isinstance(seg[0], str):
                parts.append(seg[0])
        return "".join(parts).strip()

    def translate(self, text: str) -> str:
        if not self.enabled:
            return ""
        source = (text or "").strip()
        if not source:
            return ""
        if self._contains_cjk(source):
            return source
        if source in self._cache:
            return self._cache[source]
        try:
            translated = self._translate_google_free(source)
            translated = _postprocess_translation(source, translated)
            if translated and translated != source:
                self._cache[source] = translated
                return translated
        except Exception as e:
            logger.debug(f"[IntlNewsSync] Translation skipped: {e}")
        self._cache[source] = ""
        return ""


def fetch_and_classify(max_age_hours: int = 36) -> Dict[str, List[Dict]]:
    """Fetch RSS headlines and classify into categories."""
    try:
        import feedparser
    except ImportError:
        logger.error("feedparser not installed. Run: pip install feedparser")
        return {}

    cutoff = datetime.now(timezone.utc) - timedelta(hours=max_age_hours)
    all_items = []

    for feed in RSS_FEEDS:
        try:
            parsed = feedparser.parse(feed["url"])
            for entry in parsed.entries[:30]:
                title = getattr(entry, "title", "").strip()
                summary = getattr(entry, "summary", "").strip()

                pub_time = None
                if hasattr(entry, "published_parsed") and entry.published_parsed:
                    import calendar
                    pub_time = datetime.fromtimestamp(
                        calendar.timegm(entry.published_parsed), tz=timezone.utc
                    )
                elif hasattr(entry, "updated_parsed") and entry.updated_parsed:
                    import calendar
                    pub_time = datetime.fromtimestamp(
                        calendar.timegm(entry.updated_parsed), tz=timezone.utc
                    )

                if pub_time and pub_time < cutoff:
                    continue
                if title:
                    all_items.append({
                        "title": title,
                        "summary": summary[:200] if summary else "",
                        "source": feed["name"],
                        "url": getattr(entry, "link", "") or "",
                        "published": pub_time.strftime("%Y-%m-%d %H:%M") if pub_time else "",
                        "published_dt": pub_time or datetime.now(timezone.utc),
                    })

            logger.info(f"[IntlNewsSync] {feed['name']}: fetched {len(parsed.entries)} entries")
            time.sleep(0.5)
        except Exception as e:
            logger.warning(f"[IntlNewsSync] Feed {feed['name']} failed: {e}")

    # Deduplicate
    seen: set = set()
    unique = []
    for item in all_items:
        key = re.sub(r"[^\w\s]", "", item["title"][:40].lower())
        if key not in seen:
            seen.add(key)
            unique.append(item)
    unique.sort(
        key=lambda x: (
            _priority_score((x.get("title", "") + " " + x.get("summary", "")).lower()),
            x["published_dt"],
        ),
        reverse=True,
    )

    # Classify
    translator = HeadlineTranslator()
    result: Dict[str, List] = {cat: [] for cat in CATEGORIES}
    result["其他重要"] = []
    classified: set = set()

    for item in unique:
        # Classification is title-only to avoid summary noise.
        text = item["title"].lower()
        matched = False
        for cat, keywords in CATEGORIES.items():
            if any(_keyword_match(text, kw) for kw in keywords):
                matched = True
                # Do not downgrade to lower-priority thematic categories
                # when a higher-priority category matches but is already full.
                if item["title"] not in classified and len(result[cat]) < CATEGORY_LIMIT:
                    title_zh = translator.translate(item["title"])
                    result[cat].append({
                        "title": item["title"],
                        "title_zh": title_zh,
                        "source": item["source"],
                        "url": item.get("url", ""),
                        "published": item["published"],
                        "published_at": item["published_dt"],
                    })
                    classified.add(item["title"])
                break
        if not matched and item["title"] not in classified and len(result["其他重要"]) < OTHER_LIMIT:
            title_zh = translator.translate(item["title"])
            result["其他重要"].append({
                "title": item["title"],
                "title_zh": title_zh,
                "source": item["source"],
                "url": item.get("url", ""),
                "published": item["published"],
                "published_at": item["published_dt"],
            })
            classified.add(item["title"])

    total = sum(len(v) for v in result.values())
    result = {k: v for k, v in result.items() if v}
    logger.info(f"[IntlNewsSync] {total} headlines across {len(result)} categories")
    return result


def _priority_score(text: str) -> int:
    score = 0
    for kw in PRIORITY_KEYWORDS:
        if kw in text:
            score += 2
    if len(text) < 220:
        score += 1
    return score


def _keyword_match(text: str, keyword: str) -> bool:
    """
    Keyword matcher:
    - ASCII words/phrases use boundary-aware regex matching to avoid
      substring false positives (e.g. "oil" in "turmoil", "ai" in "said").
    - Non-ASCII or symbol-heavy keywords fall back to substring matching.
    """
    if re.fullmatch(r"[a-z0-9 ]+", keyword):
        pattern = r"\b" + re.escape(keyword).replace(r"\ ", r"\s+") + r"\b"
        return re.search(pattern, text) is not None
    return keyword in text


def save_to_db(client: MongoClient, db_name: str, categories: Dict, sync_uri: str = None) -> None:
    """Save classified news snapshot to MongoDB.

    Uses replace_one + upsert on fixed _id='latest' so there is always
    exactly ONE document in the collection — the most recent snapshot.
    No TTL index needed; reading code checks fetched_at age instead.
    """
    db = client[db_name]
    col = db[COLLECTION_NAME]

    total = sum(len(v) for v in categories.values())
    doc = {
        "_id": "latest",
        "fetched_at": datetime.now(timezone.utc),
        "categories": categories,
        "total": total,
    }
    col.replace_one({"_id": "latest"}, doc, upsert=True)
    logger.info(f"[IntlNewsSync] Updated 'latest' snapshot: {total} headlines")

    flat_items = [item for items in categories.values() for item in items]
    inserted = upsert_news_articles(get_news_collection(client, db_name), flat_items)
    logger.info(f"[IntlNewsSync] Appended {inserted} new articles to news_articles")
    
    if sync_uri:
        try:
            sync_client = MongoClient(sync_uri)
            # Assuming db_name stays the same natively
            sync_col = sync_client[db_name][COLLECTION_NAME]
            sync_col.replace_one({"_id": "latest"}, doc, upsert=True)
            sync_news_col = get_news_collection(sync_client, db_name)
            upsert_news_articles(sync_news_col, flat_items)
            logger.info(f"[IntlNewsSync] Mirrored 'latest' snapshot to secondary DB")
            sync_client.close()
        except Exception as e:
            logger.warning(f"[IntlNewsSync] Failed to mirror to secondary DB: {e}")


def run_once(sync_uri: str = None) -> bool:
    """Single fetch-and-save cycle. Returns True on success."""
    settings = get_settings()
    job_date = datetime.now().strftime("%Y%m%d")
    client = MongoClient(settings.mongo_uri)
    try:
        categories = fetch_and_classify(max_age_hours=36)
        if not categories:
            logger.warning("[IntlNewsSync] No categories fetched — skipping DB write")
            record_ingestion_run(
                settings,
                "international_news",
                job_date,
                status="skipped",
                error="No categories fetched",
            )
            return False
        # Store cache in quant_data to align with other external raw datasets.
        save_to_db(client, settings.data_db, categories, sync_uri=sync_uri)
        total = sum(len(v) for v in categories.values())
        record_ingestion_run(settings, "international_news", job_date, records_changed=total)
        return True
    except Exception as e:
        record_ingestion_run(settings, "international_news", job_date, status="failed", error=str(e))
        raise
    finally:
        client.close()


def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )

    # BBC/CNBC/Yahoo RSS + Google Translate only; container proxy is scoped.
    enable_overseas_proxy()

    parser = argparse.ArgumentParser(description="International news cache sync")
    parser.add_argument("--loop", action="store_true", help="Run in loop mode")
    parser.add_argument("--interval", type=int, default=1800,
                        help="Loop interval in seconds (default: 1800 = 30min)")
    parser.add_argument("--sync-uri", type=str, default=None, help="Secondary MongoDB URI to mirror data (e.g., remote cloud db)")
    args = parser.parse_args()

    if args.loop:
        logger.info(f"[IntlNewsSync] Starting loop every {args.interval}s")
        while True:
            try:
                run_once(sync_uri=args.sync_uri)
            except Exception as e:
                logger.error(f"[IntlNewsSync] Cycle failed: {e}", exc_info=True)
            time.sleep(args.interval)
    else:
        success = run_once(sync_uri=args.sync_uri)
        sys.exit(0 if success else 1)


if __name__ == "__main__":
    main()
