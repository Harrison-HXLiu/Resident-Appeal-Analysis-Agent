"""Post-patch WAF JS challenge guards & body-read wall cap on official_global_collector_lab_p92.py."""
from pathlib import Path

P = Path(__file__).resolve().parent / "official_global_collector_lab_p92.py"


def rep(s: str, old: str, new: str) -> str:
    cnt = s.count(old)
    assert cnt == 1, f"anchor count {cnt} != 1: {old[:110]!r}"
    return s.replace(old, new, 1)


def main():
    s = P.read_text(encoding="utf-8")
    if "WAF_CHALLENGE_PARAM_RE" in s:
        print("WAF guard patch already applied")
        return

    s = rep(
        s,
        '\nBLOCK_TEXT_RE = re.compile(r"(安全验证|滑块验证|访问过于频繁|可疑的攻击行为|Jiasule|X-Via-JSL|challenge-platform|请点击.*验证)")\n',
        '\nBLOCK_TEXT_RE = re.compile(r"(安全验证|滑块验证|访问过于频繁|可疑的攻击行为|Jiasule|X-Via-JSL|challenge-platform|请点击.*验证)")\n'
        'WAF_CHALLENGE_PARAM_RE = re.compile(r"([?&](COLLCC|__jsl_clearance|__jsl_cookie|jsl_tracking|acw_sc__v2|acw_sc__v3)=)", re.I)\n'
        'BODY_READ_MAX_SECONDS = 40.0\n',
    )

    # 1. Per-response wall-clock cap in chunk loop (canonical anchor on cap_b if exists else MAX_BYTES)
    if "cap_b = MAX_BYTES_ZIP" in s:
        s = rep(
            s,
            "                    cap_b = MAX_BYTES_ZIP if url.lower().split('?')[0].endswith('.zip') else MAX_BYTES\n                    if total > cap_b:\n",
            "                    if (time.monotonic() - t0_m) > BODY_READ_MAX_SECONDS:\n"
            "                        note = 'BODY_READ_TIME_CAP_40S_PARTIAL_STOP'\n"
            "                        break\n"
            "                    cap_b = MAX_BYTES_ZIP if url.lower().split('?')[0].endswith('.zip') else MAX_BYTES\n                    if total > cap_b:\n",
        )
    else:
        s = rep(
            s,
            "                    if total > MAX_BYTES:\n",
            "                    if (time.monotonic() - t0_m) > BODY_READ_MAX_SECONDS:\n"
            "                        note = 'BODY_READ_TIME_CAP_40S_PARTIAL_STOP'\n"
            "                        break\n"
            "                    if total > MAX_BYTES:\n",
        )

    # 2. WAF challenge redirect never followed
    s = rep(
        s,
        "                if method != \"GET\":\n                    r[\"note\"] = (r.get(\"note\") or \"\") + \" POST_REDIRECT_NOT_FOLLOWED\"\n",
        "                if WAF_CHALLENGE_PARAM_RE.search(loc) or ('__jsl' in loc):\n"
        "                    self.block_host(host, 86400.0, 'WAF_JS_COOKIE_CHALLENGE_REDIRECT')\n"
        "                    raise HostBlockedNow(f'WAF JS challenge redirect from {host}: host blocked 24h, zero follow/bypass')\n"
        "                if method != \"GET\":\n                    r[\"note\"] = (r.get(\"note\") or \"\") + \" POST_REDIRECT_NOT_FOLLOWED\"\n",
    )

    # 3. robots.txt HTML non-rule fail-closed (never parse COLLCC/JS challenge HTML as allow-all robots)
    s = rep(
        s,
        "                if \"<html\" in text[:500].lower() and (\"验证\" in text or \"Access Denied\" in text):\n",
        "                has_robots_directive = bool(re.search(r'(?im)^\\s*(user-agent|disallow|allow)\\s*:', text))\n"
        "                if (WAF_CHALLENGE_PARAM_RE.search(text[:5000]) or ('COLLCC=' in text[:5000]) or ('__jsl_' in text[:5000])) or ('<html' in text[:500].lower() and not has_robots_directive) or ('<html' in text[:500].lower() and (\"验证\" in text or \"Access Denied\" in text)):\n",
    )

    P.write_text(s, encoding="utf-8", newline="\n")
    compile(s, str(P), "exec")
    print("WAF GUARD PATCH OK, lines:", len(s.splitlines()))


if __name__ == "__main__":
    main()
