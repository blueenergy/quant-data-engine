"""Tests for the related-news entity matcher."""

from __future__ import annotations

from quant_data_engine.market_events import text_entities as te
from quant_data_engine.market_events.text_entities import (
    event_entities,
    extract_entities,
    normalize_text,
    rank_news_by_entities,
)


def _canonicals(text: str) -> set[str]:
    return {hit.canonical for hit in extract_entities(text)}


def test_extract_works_without_jieba(monkeypatch):
    """The dictionary path must work when jieba is not installed."""
    monkeypatch.setattr(te, "jieba", None)
    monkeypatch.setattr(te, "pseg", None)
    entities = {hit.canonical for hit in te.extract_entities("IEDM 2026 台积电 A14")}
    assert {"IEDM", "TSMC", "A14"} <= entities


def test_normalize_text_handles_units_and_case():
    assert normalize_text("台积电 A14（1.4 纳米）") == "台积电 a14(1.4nm)"
    assert normalize_text("CoWoS 封装") == "cowos 封装"


def test_extract_iedm_entities():
    entities = _canonicals(
        "IEEE国际电子器件会议（IEDM 2026）举行，台积电或首次公开A14（1.4纳米）工艺"
    )
    assert {"IEDM", "TSMC", "A14"} <= entities


def test_extract_no_entities_from_generic_headlines():
    assert _canonicals("2026具身极限挑战赛决赛在京举行") == set()
    assert _canonicals("昌兴航空科创板IPO已受理 深耕航空航天工艺装备领域") == set()


def test_extract_aliases_and_metrics():
    assert {"TSMC", "A14"} <= _canonicals("台积电1.4 纳米工艺细节")
    assert "CPI" in _canonicals("美国11月CPI同比")
    assert "US_GOVERNMENT_FUNDING" in _canonicals("美国政府拨款到期日")


def test_extract_ticker_entity():
    assert "600000" in _canonicals("600000.SH 浦发银行公告")


def test_rank_news_by_entities_rejects_generic_and_keeps_real_coverage():
    event = {
        "title": "IEEE国际电子器件会议（IEDM 2026）举行，台积电或首次公开A14（1.4纳米）工艺",
        "metric_code": None,
    }
    pool = [
        {"title": "2026具身极限挑战赛决赛在京举行", "summary": ""},
        {"title": "中原证券联合主办2026债券市场高质量发展大会科创金融专场会议", "summary": ""},
        {"title": "云顶新耀星必妥®亮相2026心血管健康大会", "summary": ""},
        {"title": "昌兴航空科创板IPO已受理 深耕航空航天工艺装备和航空航天结构件领域", "summary": ""},
        {"title": "台积电A14工艺细节首次公开", "summary": ""},
    ]
    ranked = rank_news_by_entities(pool, event, limit=5)
    assert ranked is not None
    assert [item["title"] for item in ranked] == ["台积电A14工艺细节首次公开"]


def test_rank_news_by_entities_falls_back_when_event_has_no_entities():
    event = {"title": "某新产品发布会", "metric_code": None}
    assert rank_news_by_entities([{"title": "某新产品发布会召开"}], event, limit=5) is None


def test_theme_only_event_falls_back_to_keyword_matcher():
    event = {"title": "具身智能产业大会", "metric_code": None}
    assert rank_news_by_entities([{"title": "具身智能新品发布"}], event, limit=5) is None


def test_metric_code_adds_entity_when_title_lacks_alias():
    event = {"title": "公司公告", "metric_code": "CPI_YOY"}
    ranked = rank_news_by_entities([{"title": "美国CPI数据超预期"}], event, limit=5)
    assert ranked is not None
    assert [item["title"] for item in ranked] == ["美国CPI数据超预期"]


def test_event_entities_include_symbol_and_metric():
    event = {"title": "公司公告", "symbol": "600000.SH", "metric_code": "CPI_YOY"}
    canonicals = {hit.canonical for hit in event_entities(event)}
    assert "600000" in canonicals
    assert "CPI_YOY" in canonicals
