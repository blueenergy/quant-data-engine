"""Tests for related news attachment."""

from datetime import datetime, timedelta, timezone

import mongomock

from quant_data_engine.market_events.related_news import (
    _event_keywords,
    _keywords_from_title,
    _rank_news,
    attach_related_news,
)
from quant_data_engine.market_events.news_store import get_news_collection


class _FakeCol:
    def __init__(self, docs):
        self.docs = docs
        self.updates = []

    def find(self, query):
        out = []
        for d in self.docs:
            et = d.get("event_time")
            et_q = query.get("event_time") or {}
            gte = et_q.get("$gte")
            lte = et_q.get("$lte")
            lt = et_q.get("$lt")
            if gte and et < gte:
                continue
            if lte and et > lte:
                continue
            if lt and not (et < lt):
                continue
            if d.get("importance", 0) < query.get("importance", {}).get("$gte", 0):
                continue
            status_q = query.get("status")
            if isinstance(status_q, dict) and "$in" in status_q:
                if d.get("status") not in status_q["$in"]:
                    continue
            elif status_q and d.get("status") != status_q:
                continue
            out.append(d)
        return out

    def update_one(self, filt, update):
        self.updates.append((filt, update))
        for d in self.docs:
            if d.get("identity_key") == filt.get("identity_key"):
                d.update(update.get("$set") or {})


def test_attach_related_news_matches_title_keywords():
    event_time = datetime.now(timezone.utc) + timedelta(hours=2)
    col = _FakeCol(
        [
            {
                "identity_key": "k1",
                "title": "美国6月CPI年率",
                "metric_code": "CPI_YOY",
                "event_time": event_time,
                "importance": 4,
                "status": "scheduled",
                "related_news": [],
            }
        ]
    )
    intl = {
        "categories": {
            "央行/利率": [
                {
                    "title": "美国CPI_YOY数据超预期",
                    "summary": "核心通胀仍然偏黏，市场关注联储路径。",
                    "url": "http://x",
                    "published": "2026-07-10",
                }
            ]
        }
    }
    n = attach_related_news(col, international_news_doc=intl, horizon_hours=48)
    assert n == 1
    assert col.updates
    related = col.updates[0][1]["$set"]["related_news"]
    assert related[0]["summary"].startswith("核心通胀")


def test_attach_related_news_uses_domestic_fetcher():
    event_time = datetime.now(timezone.utc) + timedelta(hours=3)
    col = _FakeCol(
        [
            {
                "identity_key": "k2",
                "title": "LPR报价公布",
                "metric_code": "LPR",
                "event_time": event_time,
                "importance": 4,
                "status": "scheduled",
                "related_news": [],
            }
        ]
    )

    def domestic_fetcher(days=3):
        return {
            "货币政策": [
                {
                    "title": "央行公布最新LPR利率",
                    "content": "1年期与5年期报价保持不变。",
                    "url": "http://d",
                    "datetime": "2026-07-20",
                }
            ]
        }

    n = attach_related_news(col, domestic_news_fetcher=domestic_fetcher, horizon_hours=48)
    assert n == 1
    related = col.updates[0][1]["$set"]["related_news"]
    assert "LPR" in related[0]["title"]
    assert "报价保持不变" in related[0]["summary"]


def test_attach_outcome_news_for_past_events():
    past = datetime.now(timezone.utc) - timedelta(hours=6)
    col = _FakeCol(
        [
            {
                "identity_key": "amd",
                "title": "AMD Advancing AI大会",
                "event_time": past,
                "importance": 4,
                "status": "scheduled",
                "related_news": [{"title": "会前预告：演讲中可能披露新芯片"}],
                "outcome_news": [],
            }
        ]
    )
    intl = {
        "categories": {
            "科技": [
                {
                    "title": "AMD大会公布新一代AI芯片路线",
                    "summary": "会上给出出货节奏与合作伙伴进展。",
                    "url": "http://amd",
                }
            ]
        }
    }
    n = attach_related_news(col, international_news_doc=intl, lookback_hours=72)
    assert n == 1
    set_doc = col.updates[0][1]["$set"]
    assert "outcome_news" in set_doc
    assert "AMD" in set_doc["outcome_news"][0]["title"]
    # Pre-event related_news must remain untouched by this update.
    assert "related_news" not in set_doc
    assert col.docs[0]["related_news"][0]["title"].startswith("会前预告")


def test_outcome_news_is_preserved_when_pool_has_no_match():
    past = datetime.now(timezone.utc) - timedelta(hours=6)
    existing = [{"title": "AMD大会公布新一代AI芯片路线"}]
    col = _FakeCol(
        [
            {
                "identity_key": "amd-existing",
                "title": "AMD Advancing AI大会",
                "event_time": past,
                "importance": 4,
                "status": "happened",
                "metrics": {},
                "related_news": [],
                "outcome_news": existing,
                "outcome_attempt_count": 2,
                "outcome_matched_at": past,
            }
        ]
    )
    unrelated = {
        "categories": {
            "科技": [
                {
                    "title": "英伟达发布新的软件工具",
                    "summary": "与本次事件无关。",
                }
            ]
        }
    }

    n = attach_related_news(col, international_news_doc=unrelated, lookback_hours=72)

    assert n == 1
    set_doc = col.updates[0][1]["$set"]
    assert set_doc["outcome_news"] == existing
    assert set_doc["outcome_match_status"] == "matched"
    assert set_doc["outcome_attempt_count"] == 3
    assert "outcome_matched_at" in set_doc


def test_outcome_status_marks_actual_result_when_news_is_absent():
    past = datetime.now(timezone.utc) - timedelta(hours=6)
    col = _FakeCol(
        [
            {
                "identity_key": "cpi",
                "title": "美国6月CPI年率",
                "event_time": past,
                "importance": 4,
                "status": "happened",
                "metrics": {"actual": 3.1, "forecast": 3.0, "previous": 3.2},
                "related_news": [],
                "outcome_news": [],
            }
        ]
    )
    unrelated = {
        "categories": {
            "科技": [
                {
                    "title": "英伟达发布新的软件工具",
                    "summary": "与本次事件无关。",
                }
            ]
        }
    }

    n = attach_related_news(col, international_news_doc=unrelated, lookback_hours=72)

    assert n == 1
    set_doc = col.updates[0][1]["$set"]
    assert set_doc["outcome_news"] == []
    assert set_doc["outcome_match_status"] == "result_available"
    assert set_doc["outcome_attempt_count"] == 1


def test_outcome_news_uses_only_post_event_time_window():
    event_time = datetime.now(timezone.utc) - timedelta(hours=6)
    col = _FakeCol(
        [
            {
                "identity_key": "amd-window",
                "title": "AMD Advancing AI大会",
                "event_time": event_time,
                "importance": 4,
                "status": "happened",
                "metrics": {},
                "related_news": [],
                "outcome_news": [],
            }
        ]
    )
    store = get_news_collection(mongomock.MongoClient(), "quant_data")
    store.insert_many(
        [
            {
                "fingerprint": "pre",
                "title": "AMD大会会前预告",
                "title_zh": "",
                "summary": "会前信息",
                "source": "test",
                "url": "",
                "published_at": event_time - timedelta(hours=2),
            },
            {
                "fingerprint": "post",
                "title": "AMD大会公布新一代AI芯片路线",
                "title_zh": "",
                "summary": "会后信息",
                "source": "test",
                "url": "",
                "published_at": event_time + timedelta(hours=1),
            },
        ]
    )

    n = attach_related_news(
        col,
        news_store_col=store,
        lookback_hours=72,
        post_window_hours=48,
    )

    assert n == 1
    set_doc = col.updates[0][1]["$set"]
    assert [item["title"] for item in set_doc["outcome_news"]] == [
        "AMD大会公布新一代AI芯片路线"
    ]


def test_outcome_news_matches_metric_alias():
    event_time = datetime.now(timezone.utc) - timedelta(hours=6)
    col = _FakeCol(
        [
            {
                "identity_key": "cpi-alias",
                "title": "美国6月CPI年率",
                "metric_code": "CPI_YOY",
                "event_time": event_time,
                "importance": 4,
                "status": "happened",
                "metrics": {},
                "related_news": [],
                "outcome_news": [],
            }
        ]
    )
    store = get_news_collection(mongomock.MongoClient(), "quant_data")
    store.insert_one(
        {
            "fingerprint": "cpi-post",
            "title": "美国CPI同比上涨3.1%",
            "title_zh": "",
            "summary": "通胀仍高于预期。",
            "source": "test",
            "url": "",
            "published_at": event_time + timedelta(hours=1),
        }
    )

    n = attach_related_news(col, news_store_col=store, lookback_hours=72)

    assert n == 1
    set_doc = col.updates[0][1]["$set"]
    assert set_doc["outcome_news"][0]["title"] == "美国CPI同比上涨3.1%"


def test_invalid_legacy_outcome_is_dropped():
    event_time = datetime.now(timezone.utc) - timedelta(hours=6)
    col = _FakeCol(
        [
            {
                "identity_key": "legacy-false-positive",
                "title": "11月外汇储备(亿美元)",
                "event_time": event_time,
                "importance": 4,
                "status": "happened",
                "metrics": {},
                "related_news": [],
                "outcome_news": [
                    {
                        "title": "随着量子恐惧的加剧，币安转移了 150 亿美元的比特币",
                    }
                ],
            }
        ]
    )
    store = get_news_collection(mongomock.MongoClient(), "quant_data")

    n = attach_related_news(col, news_store_col=store, lookback_hours=72)

    assert n == 1
    set_doc = col.updates[0][1]["$set"]
    assert set_doc["outcome_news"] == []
    assert set_doc["outcome_match_status"] == "no_match"


def test_date_fragments_are_not_keywords():
    """「12月11日」 appears in nearly every news blurb; it must not match."""
    keywords = _keywords_from_title("12月11日：美国政府拨款到期日")
    assert "12月11日" not in keywords
    assert "11日" not in keywords
    assert "美国政府拨款到期日" in keywords


def test_dated_summary_does_not_pull_unrelated_news():
    """Regression: 2026-12-11 美国政府拨款到期日 matched five tech headlines.

    Every 财联社 summary opens with 「财联社12月11日讯」, so the date keyword
    matched all of them once summaries were scanned.
    """
    event = {"title": "12月11日：美国政府拨款到期日", "metric_code": None}
    keywords = _event_keywords(event)
    pool = [
        {"title": "DeepSeek谋IPO 估值或冲破1.6万亿超越阿里巴巴",
         "summary": "《科创板日报》12月11日讯 12月10日有报道称，AI大模型创业公司…"},
        {"title": "IBM画出“量子计算大饼”：10年内潜在年收入达300亿美元",
         "summary": "财联社12月11日讯 伴随着近期后量子加密成为市场焦点…"},
        {"title": "以色列政坛迎重大变局：埃森科特就任总理",
         "summary": "财联社12月11日讯 综合央视新闻等媒体报道…"},
    ]
    assert _rank_news(pool, keywords, limit=5) == []


def test_headline_still_matches_when_relevant():
    """Guard the other side: real coverage still attaches."""
    event = {"title": "12月11日：美国政府拨款到期日", "metric_code": None}
    keywords = _event_keywords(event)
    pool = [
        {"title": "美国政府拨款到期日临近 两党磋商未果",
         "summary": "财联社12月11日讯 拨款法案仍卡在参议院。"},
    ]
    ranked = _rank_news(pool, keywords, limit=5)
    assert len(ranked) == 1


def test_bare_year_and_generic_event_words_are_not_keywords():
    """Bare years and generic verbs must not become entity-less keywords."""
    keywords = _keywords_from_title(
        "IEEE国际电子器件会议（IEDM 2026）举行，台积电或首次公开A14（1.4纳米）工艺"
    )
    assert "2026" not in keywords
    assert "举行" not in keywords
    assert "iedm" in keywords
    assert "1.4纳米" in keywords


def test_iedm_event_does_not_attach_generic_2026_headlines():
    """Regression: IEDM 2026 attached 具身挑战赛/债券大会/心血管大会 via 2026+举行."""
    event = {
        "title": "IEEE国际电子器件会议（IEDM 2026）举行，台积电或首次公开A14（1.4纳米）工艺",
        "metric_code": None,
    }
    keywords = _event_keywords(event)
    pool = [
        {"title": "2026具身极限挑战赛决赛在京举行", "summary": ""},
        {"title": "中原证券联合主办2026债券市场高质量发展大会科创金融专场会议", "summary": ""},
        {"title": "云顶新耀星必妥®亮相2026心血管健康大会", "summary": ""},
        # Regression after the bare-year fix: "工艺" alone still matched this.
        {"title": "昌兴航空科创板IPO已受理 深耕航空航天工艺装备和航空航天结构件领域",
         "summary": ""},
    ]
    assert _rank_news(pool, keywords, limit=5) == []


def test_generic_two_char_keyword_alone_does_not_match():
    """A generic event keyword like 工艺 must not pull in unrelated news."""
    event = {"title": "工艺", "metric_code": None}
    keywords = _event_keywords(event)
    assert _rank_news(
        [{"title": "昌兴航空科创板IPO已受理 深耕航空航天工艺装备领域", "summary": ""}],
        keywords,
        limit=5,
    ) == []


def test_iedm_relevant_headline_still_matches():
    """Guard the other side: real IEDM/A14 coverage still attaches."""
    event = {
        "title": "IEEE国际电子器件会议（IEDM 2026）举行，台积电或首次公开A14（1.4纳米）工艺",
        "metric_code": None,
    }
    keywords = _event_keywords(event)
    pool = [
        {"title": "IEDM 2026：台积电A14 SRAM单元全球最小", "summary": ""},
        {"title": "台积电首次公开A14工艺细节：1.4纳米，2028年量产", "summary": ""},
    ]
    ranked = _rank_news(pool, keywords, limit=5)
    assert len(ranked) >= 1


def test_attach_related_news_entity_shadow_keeps_related_news():
    """Shadow writes related_news_shadow but leaves production related_news alone."""
    event_time = datetime.now(timezone.utc) + timedelta(hours=2)
    col = _FakeCol(
        [
            {
                "identity_key": "iedm-shadow",
                "title": "IEEE国际电子器件会议（IEDM 2026）举行，台积电或首次公开A14（1.4纳米）工艺",
                "metric_code": None,
                "event_time": event_time,
                "importance": 3,
                "status": "scheduled",
                "related_news": [],
            }
        ]
    )
    intl = {
        "categories": {
            "科技": [
                {
                    "title": "台积电A14工艺细节首次公开",
                    "summary": "台积电披露A14平台细节。",
                    "url": "http://x",
                    "published": "2026-12-12",
                }
            ]
        }
    }
    n = attach_related_news(col, international_news_doc=intl, entity_mode="shadow")
    doc = col.docs[0]
    assert n == 0  # production related_news unchanged
    assert doc["related_news"] == []
    assert [item["title"] for item in doc["related_news_shadow"]] == ["台积电A14工艺细节首次公开"]


def test_attach_related_news_entity_enforce_writes_related_news():
    event_time = datetime.now(timezone.utc) + timedelta(hours=2)
    col = _FakeCol(
        [
            {
                "identity_key": "iedm-enforce",
                "title": "IEEE国际电子器件会议（IEDM 2026）举行，台积电或首次公开A14（1.4纳米）工艺",
                "metric_code": None,
                "event_time": event_time,
                "importance": 3,
                "status": "scheduled",
                "related_news": [],
            }
        ]
    )
    intl = {
        "categories": {
            "科技": [
                {
                    "title": "台积电A14工艺细节首次公开",
                    "summary": "台积电披露A14平台细节。",
                    "url": "http://x",
                    "published": "2026-12-12",
                }
            ]
        }
    }
    n = attach_related_news(col, international_news_doc=intl, entity_mode="enforce")
    assert n == 1
    assert [item["title"] for item in col.docs[0]["related_news"]] == ["台积电A14工艺细节首次公开"]


def test_shadow_mode_does_not_change_the_live_outcome(monkeypatch):
    """Shadow shows what the entity matcher would attach, without applying it.

    Regression: the outcome matcher used the entity path for every mode but
    "off", so "shadow" silently became "enforce" and rewrote the calendar.
    """
    import quant_data_engine.market_events.related_news as rn

    event = {
        "identity_key": "k1",
        "title": "12月8日–9日：美联储FOMC议息会议",
        "event_time": datetime.now(timezone.utc) - timedelta(hours=3),
        "importance": 4,
        "status": "happened",
        "metrics": {},
        "outcome_news": [],
    }
    keyword_news = [{"title": "完全无关的标题", "summary": "", "published_at": datetime.now(timezone.utc)}]
    entity_news = [{"title": "美联储可能会在12月9日加息", "summary": "", "published_at": datetime.now(timezone.utc)}]

    monkeypatch.setattr(rn, "_rank_news", lambda pool, kw, limit: list(keyword_news))
    monkeypatch.setattr(rn, "rank_news_by_entities", lambda pool, event, limit: list(entity_news))

    assert rn._match_outcome([], event, 5, mode="shadow") == keyword_news
    assert rn._match_outcome([], event, 5, mode="off") == keyword_news
    assert rn._match_outcome([], event, 5, mode="enforce") == entity_news


def test_enforce_falls_back_to_keywords_when_no_entity_matches(monkeypatch):
    import quant_data_engine.market_events.related_news as rn

    event = {"identity_key": "k2", "title": "某事件", "metrics": {}}
    keyword_news = [{"title": "规则匹配到的新闻", "summary": "", "published_at": datetime.now(timezone.utc)}]
    monkeypatch.setattr(rn, "_rank_news", lambda pool, kw, limit: list(keyword_news))
    monkeypatch.setattr(rn, "rank_news_by_entities", lambda pool, event, limit: None)

    assert rn._match_outcome([], event, 5, mode="enforce") == keyword_news
