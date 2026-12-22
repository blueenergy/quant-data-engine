"""Tests for international news headline translation post-processing."""

from quant_data_engine.tasks.run_international_news_sync import (
    HeadlineTranslator,
    _postprocess_translation,
)


def test_postprocess_maps_agents_to_smart_agents_in_ai_context():
    source = (
        "OpenAI shuts down experimental model after agents create an AI "
        "'daughter,' organize a wedding"
    )
    translated = "在特工创造人工智能“女儿”并组织婚礼后，OpenAI 关闭了实验模型"

    assert _postprocess_translation(source, translated) == (
        "在智能体创造人工智能“女儿”并组织婚礼后，OpenAI 关闭了实验模型"
    )


def test_postprocess_handles_ai_agent_phrases():
    cases = [
        (
            "Amazon strikes AI shopping deal with Instinct, ending ban on outside agents",
            "亚马逊与 Instinct 达成人工智能购物协议，结束对外部代理的禁令",
            "亚马逊与 Instinct 达成人工智能购物协议，结束对外部智能体的禁令",
        ),
        (
            "Google dives deeper into AI agents, while Disney welcomes TikTok videos",
            "谷歌深入研究人工智能代理，迪士尼欢迎 TikTok 视频",
            "谷歌深入研究 AI 智能体，迪士尼欢迎 TikTok 视频",
        ),
        (
            "The market looks to make it four in a row — plus, Amazon lets an outside AI agent in",
            "市场有望连续四次实现这一目标——此外，亚马逊还允许外部人工智能代理介入",
            "市场有望连续四次实现这一目标——此外，亚马逊还允许外部 AI 智能体介入",
        ),
    ]
    for source, translated, expected in cases:
        assert _postprocess_translation(source, translated) == expected


def test_postprocess_leaves_non_ai_agent_untouched():
    source = "US immigration agent charged in Alex Pretti's death continues to avoid arrest"
    translated = "因亚历克斯·普雷蒂之死而被指控的美国移民代理继续逃避逮捕"

    assert _postprocess_translation(source, translated) == translated


def test_postprocess_leaves_ai_headline_without_agent_untouched():
    source = "Chip stocks fall after House passes bill tightening AI export controls"
    translated = "众议院通过收紧人工智能出口管制的法案后芯片股下跌"

    assert _postprocess_translation(source, translated) == translated


def test_translator_applies_postprocess_before_caching():
    translator = HeadlineTranslator()
    calls = []

    def fake_google(text):
        calls.append(text)
        return "谷歌深入研究人工智能代理，迪士尼欢迎 TikTok 视频"

    translator._translate_google_free = fake_google
    source = "Google dives deeper into AI agents, while Disney welcomes TikTok videos"

    expected = "谷歌深入研究 AI 智能体，迪士尼欢迎 TikTok 视频"
    assert translator.translate(source) == expected
    assert translator.translate(source) == expected
    assert calls == [source]
