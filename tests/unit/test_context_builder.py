"""Business-rule context budgeting."""

from datamate.agent.context.builder import compact_business_rules


def test_business_rules_can_disable_character_truncation():
    text = (
        "## 1. Đơn hàng\n"
        "| Luật | Mặc định |\n"
        "|---|---|\n"
        "| Bán chạy | theo số lượng quy cơ bản |\n"
        + ("| padding | abcdefgh |\n" * 100)
        + "## 9. Scoring\nNội dung chấm điểm không đưa vào agent"
    )

    compact = compact_business_rules(text, max_chars=200)
    full = compact_business_rules(text, max_chars=None)

    assert len(compact) == 200
    assert "Bán chạy" in full
    assert "padding" in full
    assert "Nội dung chấm điểm" not in full
