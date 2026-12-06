from __future__ import annotations

import json
from pathlib import Path

import pytest

from national_agent.phase2.privacy import (
    PrivacyConfigurationError,
    redact_record,
    redact_text,
    rules_version,
    scan_text,
)


SYNTHETIC_PHONE = "13812345678"
SYNTHETIC_LANDLINE = "025-00000000"
SYNTHETIC_ID = "000000000000000000"
SYNTHETIC_EMAIL = "test.user@example.com"
SYNTHETIC_ACCOUNT = "abc_123456"
SYNTHETIC_NAME = "张三"
SYNTHETIC_ADDRESS = "北京市朝阳区示例路88号SOHO现代城B座1203"


def test_rules_version_and_phase1_reuse() -> None:
    assert rules_version() == "phase2-privacy-v0.2.2-candidate"
    # URL and line-start salutation are Phase 1 behaviours and must remain active.
    assert "url" in scan_text("详见 https://example.com/path")
    assert "name" in scan_text("周望珅： 您好，已收悉。")


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        (f"手机{SYNTHETIC_PHONE}", "phone"),
        (f"座机{SYNTHETIC_LANDLINE}转801", "landline"),
        (f"身份证{SYNTHETIC_ID}", "id_card"),
        (f"邮箱{SYNTHETIC_EMAIL}", "email"),
        (f"账号：{SYNTHETIC_ACCOUNT}", "account"),
        (f"姓名：{SYNTHETIC_NAME}", "name"),
        (f"地址：{SYNTHETIC_ADDRESS}", "address"),
    ],
)
def test_scan_text_categories(text: str, expected: str) -> None:
    flags = scan_text(text)
    assert expected in flags
    assert all(isinstance(flag, str) for flag in flags)


def test_redact_record_standard_keys_and_no_mutation() -> None:
    row = {
        "record_id": "synthetic-001",
        "title": f"{SYNTHETIC_NAME}：投诉",
        "content": f"手机{SYNTHETIC_PHONE}，地址：{SYNTHETIC_ADDRESS}",
        "reply": f"账号：{SYNTHETIC_ACCOUNT}",
    }
    original = dict(row)
    masked, flags = redact_record(row)

    assert row == original
    assert {"title_masked", "content_masked", "reply_masked"} <= set(masked)
    assert SYNTHETIC_NAME not in masked["title_masked"]
    assert SYNTHETIC_PHONE not in masked["content_masked"]
    assert SYNTHETIC_ADDRESS not in masked["content_masked"]
    assert SYNTHETIC_ACCOUNT not in masked["reply_masked"]
    assert {"phone", "address", "account", "name"} <= set(flags)
    # Raw aliases are masked too, so callers cannot accidentally export them.
    assert SYNTHETIC_PHONE not in masked["content"]
    assert SYNTHETIC_ACCOUNT not in masked["reply"]


def test_long_labeled_address_masks_through_sentence_end() -> None:
    text = "住址：" + "合成地址说明" * 30 + "88栋1203室。后续公共说明"
    masked = redact_text(text)
    assert "88栋1203室" not in masked
    assert "后续公共说明" in masked


def test_explicit_name_propagates_only_within_same_record() -> None:
    row = {
        "title": f"联系人：{SYNTHETIC_NAME}",
        "content": f"{SYNTHETIC_NAME}反映道路积水，希望尽快修复。",
        "reply": f"{SYNTHETIC_NAME}您好，已收悉。",
        "metadata": {"note": f"经办人:{SYNTHETIC_NAME}"},
    }
    masked, flags = redact_record(row)
    serialised = json.dumps(masked, ensure_ascii=False)
    assert SYNTHETIC_NAME not in serialised
    assert "name" in flags
    assert "道路积水" in masked["content_masked"]
    assert "尽快修复" in masked["content_masked"]
    # No cross-record/global dictionary is retained.
    assert redact_text(f"{SYNTHETIC_NAME}去买菜") == f"{SYNTHETIC_NAME}去买菜"


def test_name_propagation_does_not_spread_structural_words() -> None:
    masked, flags = redact_record({"title": "联系人：反映", "content": "反映道路积水，希望修复。"})
    assert masked["content"] == "反映道路积水,希望修复。"
    assert masked["title"].endswith("[姓名已脱敏]")
    assert "name" in flags


def test_professions_titles_and_common_words_do_not_propagate() -> None:
    first, _ = redact_record({"title": "联系人：居民", "content": "居民反映问题"})
    assert first["content"] == "居民反映问题"
    second, second_flags = redact_record({"content": "居民反映问题"})
    assert second["content"] == "居民反映问题"
    assert "name" not in second_flags

    row = {
        "title": "我是医生",
        "content": "医生姓名：张三，医生坐诊。",
        "reply": "张三已收悉，医生继续坐诊。",
    }
    masked, flags = redact_record(row)
    assert "医生姓名" in masked["content_masked"]
    assert "医生坐诊" in masked["content_masked"]
    assert "医生继续坐诊" in masked["reply_masked"]
    assert SYNTHETIC_NAME not in masked["content_masked"]
    assert SYNTHETIC_NAME not in masked["reply_masked"]
    assert "name" in flags


def test_name_propagation_uses_boundaries_not_substrings() -> None:
    row = {
        "title": "联系人：张三",
        "content": "张三丰不是张三；张三反映道路积水。",
        "reply": "姓名：Ann；Annual remains Ann.",
    }
    masked, _ = redact_record(row)
    assert "张三丰" in masked["content_masked"]
    assert "不是张三" not in masked["content_masked"]
    assert "不是[姓名已脱敏]" in masked["content_masked"]
    assert "张三反映" not in masked["content_masked"]
    assert "[姓名已脱敏]反映道路积水" in masked["content_masked"]
    assert "Annual remains" in masked["reply_masked"]
    assert "Ann." not in masked["reply_masked"]

    connected, _ = redact_record({
        "title": "姓名：张三",
        "content": "与张三反映。请张三反映。联系电话张三。",
    })
    assert SYNTHETIC_NAME not in connected["content_masked"]
    assert "与[姓名已脱敏]反映" in connected["content_masked"]
    assert "请[姓名已脱敏]反映" in connected["content_masked"]
    assert "联系电话[姓名已脱敏]" in connected["content_masked"]

    long_name, _ = redact_record({"title": "姓名：欧阳娜娜", "content": "与欧阳娜娜反映。"})
    assert "欧阳娜娜" not in long_name["content_masked"]
    assert "与[姓名已脱敏]反映" in long_name["content_masked"]


@pytest.mark.parametrize("suffix", ["去买菜", "师傅", "同志", "先生", "女士"])
def test_explicit_name_propagates_before_common_verbs_and_titles(suffix: str) -> None:
    masked, flags = redact_record({"title": "联系人：张三", "content": f"张三{suffix}"})
    assert SYNTHETIC_NAME not in masked["content_masked"]
    assert suffix in masked["content_masked"]
    assert "name" in flags


def test_redact_record_aliases_and_empty_defaults() -> None:
    masked, flags = redact_record(
        {
            "subject": f"联系人：{SYNTHETIC_NAME}",
            "body": f"邮箱{SYNTHETIC_EMAIL}",
            "reply_body": f"座机{SYNTHETIC_LANDLINE}",
        }
    )
    assert SYNTHETIC_NAME not in masked["title_masked"]
    assert SYNTHETIC_EMAIL not in masked["content_masked"]
    assert SYNTHETIC_LANDLINE not in masked["reply_masked"]
    assert {"name", "email", "landline"} <= set(flags)

    empty, empty_flags = redact_record({"record_id": "synthetic-002"})
    assert empty["title_masked"] == ""
    assert empty["content_masked"] == ""
    assert empty["reply_masked"] == ""
    assert empty_flags == []


def test_nested_values_are_masked_without_mutating_input() -> None:
    row = {
        "metadata": {"note": f"手机{SYNTHETIC_PHONE}"},
        "items": [f"邮箱{SYNTHETIC_EMAIL}", {"owner": f"姓名：{SYNTHETIC_NAME}"}],
    }
    masked, flags = redact_record(row)
    assert SYNTHETIC_PHONE not in str(masked)
    assert SYNTHETIC_EMAIL not in str(masked)
    assert SYNTHETIC_NAME not in str(masked)
    assert SYNTHETIC_PHONE in str(row)
    assert {"phone", "email", "name"} <= set(flags)


def test_numeric_identifiers_are_masked_but_small_numbers_preserved() -> None:
    masked, flags = redact_record({"phone": 13812345678, "count": 3, "year": 2026})
    assert masked["phone"] == "[手机号已脱敏]"
    assert masked["count"] == 3
    assert masked["year"] == 2026
    assert "phone" in flags


def test_structured_labels_are_not_misclassified_as_names() -> None:
    masked = redact_text(f"账号：{SYNTHETIC_ACCOUNT}")
    assert masked.startswith("账号:")
    assert SYNTHETIC_ACCOUNT not in masked
    assert "account" in scan_text(f"账号：{SYNTHETIC_ACCOUNT}")


def test_clean_text_and_coarse_location_have_no_flags() -> None:
    assert scan_text("普通描述性文本，城市上海，2026年12月1日。") == []
    assert redact_text("地址：上海市") == "地址:上海市"


def test_fullwidth_and_zero_width_obfuscation_is_normalized() -> None:
    text = "手机１３８１２３４５６７８，邮箱test＠example.com"
    masked = redact_text(text)
    assert "１３８" not in masked
    assert "test＠example.com" not in masked
    assert {"phone", "email"} <= set(scan_text(text))

    zero_width = "手机138\u200b12345678"
    assert "phone" in scan_text(zero_width)
    assert "138\u200b12345678" not in redact_text(zero_width)


def test_unlabeled_name_is_documented_residual_risk() -> None:
    # Regex cannot reliably distinguish an unlabeled personal name from ordinary
    # Chinese words.  The module must not claim this case is safely detected.
    assert scan_text("张三去买菜") == []


def test_flags_and_errors_do_not_echo_raw_values() -> None:
    flags = scan_text(f"手机{SYNTHETIC_PHONE}，邮箱{SYNTHETIC_EMAIL}")
    assert SYNTHETIC_PHONE not in flags
    assert SYNTHETIC_EMAIL not in flags
    with pytest.raises(TypeError) as excinfo:
        redact_record("not-a-mapping")  # type: ignore[arg-type]
    assert SYNTHETIC_PHONE not in str(excinfo.value)


def test_config_is_json_compatible_yaml() -> None:
    path = Path(__file__).resolve().parents[1] / "configs" / "privacy_rules.yaml"
    config = json.loads(path.read_text(encoding="utf-8"))
    assert config["version"] == "phase2-privacy-v0.2.2-candidate"
    assert set(config["categories"]) >= {
        "phone",
        "landline",
        "id_card",
        "email",
        "account",
        "name",
        "address",
    }
    assert config["residual_risks"]


def test_missing_configuration_fails_closed(monkeypatch: pytest.MonkeyPatch) -> None:
    import national_agent.phase2.privacy as privacy

    monkeypatch.setattr(privacy, "_RULES", None)
    monkeypatch.setattr(privacy, "_NORMALIZATION", None)
    monkeypatch.setenv("NATIONAL_PRIVACY_RULES", "Z:\\definitely-missing-privacy-rules.yaml")
    with pytest.raises(PrivacyConfigurationError):
        privacy.scan_text("safe text")


def test_name_propagation_fixed_point_masks_adjacent_labeled_names() -> None:
    # 张三 is directly followed by the surname opening 李四; the first pass blocks
    # 张三 via the surname-continuation guard and only masking 李四 unblocks it.
    row = {"title": "姓名：张三；联系人：李四", "content": "张三李四反映道路积水。"}
    masked, flags = redact_record(row)
    assert "name" in flags
    assert "[姓名已脱敏][姓名已脱敏]" in masked["content_masked"]
    assert "张三" not in masked["content_masked"]
    assert "李四" not in masked["content_masked"]


def test_name_masking_is_identical_across_hash_seeds(tmp_path: Path) -> None:
    import os
    import subprocess
    import sys

    snippet = (
        "import hashlib, json\n"
        "from national_agent.phase2.privacy import redact_record\n"
        "names = ['张三', '李四', '王五', '赵六', '钱七', '孙八', '周九', '吴十']\n"
        "title = '；'.join(f'联系人：{name}' for name in names)\n"
        "content = '张三李四反映情况。' + '、'.join(names) + '；' + '、'.join(reversed(names))\n"
        "reply = '吴十已收悉，张三再见。'\n"
        "masked, _ = redact_record({'title': title, 'content': content, 'reply': reply})\n"
        "payload = json.dumps({key: masked[key] for key in ('title_masked', 'content_masked', 'reply_masked')},"
        " ensure_ascii=False, sort_keys=True)\n"
        "print(hashlib.sha256(payload.encode('utf-8')).hexdigest())\n"
    )
    outputs = []
    for seed in ("0", "1", "2", "3"):
        env = dict(os.environ)
        env["PYTHONHASHSEED"] = seed
        env["PYTHONNOUSERSITE"] = "1"
        src_dir = str(Path(__file__).resolve().parents[1] / "src")
        existing = env.get("PYTHONPATH")
        env["PYTHONPATH"] = src_dir if not existing else src_dir + os.pathsep + existing
        proc = subprocess.run(
            [sys.executable, "-s", "-X", "utf8", "-c", snippet],
            capture_output=True, text=True, encoding="utf-8", errors="replace",
            env=env, timeout=180, cwd=str(tmp_path),
        )
        assert proc.returncode == 0, proc.stderr
        outputs.append(proc.stdout.strip())
    assert len(set(outputs)) == 1


def test_phone_masking_covers_newline_and_tab_separators() -> None:
    # v0.2.2: separators inside an 11-digit mobile may be any whitespace, not only space/hyphen.
    for separator in ("\n", "\t"):
        text = f"联系电话138{separator}1234{separator}5678，请回电。"
        assert "phone" in scan_text(text)
        masked = redact_text(text)
        assert "[手机号已脱敏]" in masked
        assert "138" not in masked and "5678" not in masked
