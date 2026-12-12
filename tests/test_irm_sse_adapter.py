"""Tests for the Shanghai e-interaction HTML adapter."""

from __future__ import annotations

from datetime import datetime

from quant_data_engine.sentiment.adapters import irm_sse
from quant_data_engine.sentiment.schema import BJ_TZ

_ITEM = """
<div class="m_feed_item" id="item-1810777">
  <div class="m_feed_detail m_qa_detail">
    <div class="m_feed_face">
      <a rel="face" uid="327569" href="user.do?uid=327569" title="投资者_1773994313876">
        <img title="投资者_1773994313876" src="x.png"></a>
      <p>投资者_1773994313876</p>
    </div>
    <div class="m_feed_cnt">
      <div class="m_feed_txt" id="m_feed_txt-1810777">
        <a href='user.do?uid=765' >:中航重机(600765)</a>董秘您好，请问市值管理有何安排？
      </div>
      <div class="m_feed_func">
        <div class="m_feed_from">
          <span>2026年11月20日 14:08</span><em>来自</em><a href="javascript:;">网站</a>
        </div>
      </div>
    </div>
  </div>
  <div class="m_feed_detail m_qa">
    <div class="a_tit"><em>◆</em><span>◆</span></div>
    <div class="m_feed_face">
      <a class="ansface" rel="tag" uid="765" href="user.do?uid=765" title="中航重机">
        <img title="中航重机" src="y.png"></a>
      <p>中航重机</p>
    </div>
    <div class="m_feed_cnt">
      <div class="m_feed_txt" id="m_feed_txt-1810777">
        尊敬的投资者您好！公司制定了市值管理制度，感谢关注。
      </div>
      <div class="m_feed_func top10">
        <div class="m_feed_from">
          <span>42分钟前</span><em>来自</em><a href="javascript:;">网站</a>
        </div>
      </div>
    </div>
  </div>
</div>
"""

# Fixed old answer time for the cursor test; the production fixture uses a
# relative time ("42分钟前") which would drift as the test clock advances.
_OLD_ITEM = _ITEM.replace("<span>42分钟前</span>", "<span>2025年1月1日 10:00</span>")


def test_parse_feed_extracts_question_answer_and_times():
    now = datetime(2026, 12, 11, 15, 0, tzinfo=BJ_TZ)
    docs = irm_sse.parse_feed(_ITEM, now_bj=now)
    assert len(docs) == 1
    doc = docs[0]
    assert doc["source"] == "irm_sse"
    assert doc["source_id"] == "1810777"
    assert doc["ts_code"] == "600765.SH"
    assert doc["name"] == "中航重机"
    assert doc["q"] == "董秘您好，请问市值管理有何安排？"
    assert doc["a"] == "尊敬的投资者您好！公司制定了市值管理制度，感谢关注。"
    assert doc["trade_date"] == "20261211"  # SH: reply date
    assert doc["answer_date"] == "20261211"
    assert doc["q_time"] == "2026-11-20 14:08:00"
    assert doc["a_time"] == "2026-12-11 14:18:00"
    assert doc["a_time_precision"] == "relative"
    assert doc["author_name"] == "投资者_1773994313876"
    assert doc["pub_client"] == "网站"
    assert doc["url"].endswith("weiboId=1810777")


def test_parse_feed_skips_unanswered_items():
    unanswered = _ITEM.replace(
        '<div class="m_feed_detail m_qa">',
        '<div class="m_feed_detail m_qa_hidden">',
    )
    assert irm_sse.parse_feed(unanswered) == []


class _Resp:
    def __init__(self, text):
        self.text = text

    def raise_for_status(self):
        return None


class _Session:
    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []

    def request(self, method, url, timeout=None, **kwargs):
        self.calls.append({"method": method, "url": url, **kwargs})
        return self.responses.pop(0)


def test_fetch_stops_after_older_page():
    session = _Session(
        [
            _Resp(_OLD_ITEM),
            _Resp(_OLD_ITEM.replace("item-1810777", "item-1810776")),
        ]
    )
    cursor = datetime(2026, 12, 12, tzinfo=BJ_TZ)
    docs = irm_sse.fetch_recent_qa(session=session, max_pages=3, stop_before=cursor)
    # The fixed answer time (2025-01-01) is older than the cursor, so page 1
    # already ends the walk; this must not depend on the wall clock.
    assert len(docs) == 1
    assert len(session.calls) == 1
