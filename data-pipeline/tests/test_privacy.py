from national_agent.privacy.redaction import contains_sensitive_patterns, redact_text


def test_redact_common_identifiers() -> None:
    result = redact_text("电话13812345678，座机025-00000000，身份证000000000000000000，邮箱test@example.com，地址：苏州市某小区12栋。")
    assert "13812345678" not in result.text
    assert "025-00000000" not in result.text
    assert "000000000000000000" not in result.text
    assert "test@example.com" not in result.text
    assert "苏州市某小区12栋" not in result.text
    assert {"phone", "landline", "id_card", "email", "address"} <= set(result.counts)


def test_redact_salutation_name() -> None:
    result = redact_text("周望珅： 您好，已收悉。")
    assert "周望珅" not in result.text
    assert "[姓名已脱敏]" in result.text


def test_sensitive_pattern_detection() -> None:
    assert "phone" in contains_sensitive_patterns("13812345678")
    assert contains_sensitive_patterns("普通描述性文本") == []
