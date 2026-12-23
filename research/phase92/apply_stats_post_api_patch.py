"""Final post-patch on official_global_collector_lab_p92.py: stats POST support, raw JSON/JS saving, PDF/ZIP caps."""
from pathlib import Path

P = Path(__file__).resolve().parent / "official_global_collector_lab_p92.py"


def rep(s: str, old: str, new: str) -> str:
    cnt = s.count(old)
    assert cnt == 1, f"anchor count {cnt} != 1: {old[:120]!r}"
    return s.replace(old, new, 1)


def main():
    s = P.read_text(encoding="utf-8")
    if "SAVED_JSON_API_FOR_OFFLINE_PARSE" in s:
        print("Already applied stats_post patch")
        return

    # 1. Allow .js in url_allowed (never auto-followed by discover_children; explicit enqueues only)
    s = rep(
        s,
        'if lowp.endswith((".rar", ".7z", ".exe", ".mp4", ".wmv", ".avi", ".css", ".js", ".ico", ".mp3", ".wps")):',
        'if lowp.endswith((".rar", ".7z", ".exe", ".mp4", ".wmv", ".avi", ".css", ".ico", ".mp3", ".wps")):',
    )

    # 2. Non-message get_with_redirects passes method/body_form from queue row (default GET)
    s = rep(
        s,
        "        try:\n            res = self.get_with_redirects(url, is_robots=False)\n",
        "        try:\n"
        "            _m_meth = (row['method'] or 'GET') if 'method' in row.keys() else 'GET'\n"
        "            _m_body = json.loads(row['body_form']) if ('body_form' in row.keys() and row['body_form']) else None\n"
        "            _m_bj = bool(row['body_is_json']) if 'body_is_json' in row.keys() else False\n"
        "            res = self.get_with_redirects(url, is_robots=False, method=_m_meth, body_form=_m_body, body_is_json=_m_bj)\n",
    )

    # 3. Per-URL size cap & body read time cap inside chunk loop
    s = rep(
        s,
        "                    if (time.monotonic() - t0_m) > BODY_READ_MAX_SECONDS:\n"
        "                        note = 'BODY_READ_TIME_CAP_40S_PARTIAL_STOP'\n"
        "                        break\n"
        "                    if total > MAX_BYTES:\n",
        "                    _lowu = url.lower().split('?')[0]\n"
        "                    _is_big_doc = ('.pdf' in url.lower() or '.zip' in url.lower())\n"
        "                    _time_cap = 90.0 if _is_big_doc else 30.0\n"
        "                    if (time.monotonic() - t0_m) > _time_cap:\n"
        "                        note = f'BODY_READ_TIME_CAP_{int(_time_cap)}S_PARTIAL_STOP'\n"
        "                        break\n"
        "                    cap_b = 80 * 1024 * 1024 if _is_big_doc else MAX_BYTES\n"
        "                    if total > cap_b:\n",
    )

    # 4. Create raw_json and raw_js directories
    s = rep(
        s,
        'for sub in ("raw_html", "raw_pdf", "raw_doc", "raw_img", "raw_xls", "raw_zip"):',
        'for sub in ("raw_html", "raw_pdf", "raw_doc", "raw_img", "raw_xls", "raw_zip", "raw_json", "raw_js"):',
    )

    # 5. Save raw JSON API and JS responses before HTML parsing branch
    s = rep(
        s,
        "        else:\n            # HTML content: block WAF pages immediately\n",
        "        elif 'json' in ct or (body[:1] in (b'{', b'[') and kind not in ('msg_list', 'msg_detail')):\n"
        "            sha = sha256_bytes(body)\n"
        "            fp = WORK / 'raw_json' / f'{sha[:32]}.json'\n"
        "            fp.write_bytes(body)\n"
        "            saved_raw_path = str(fp)\n"
        "            self.bin_count += 1\n"
        "            with (WORK / 'bin_manifest.jsonl').open('a', encoding='utf-8') as mf:\n"
        "                mf.write(json.dumps({'path': str(fp), 'kind': 'json_api', 'sha256': sha, 'bytes': len(body), 'url': url, 'final_url': final_url, 'city_ids': cid_rows, 'fetched_at': now_iso}, ensure_ascii=False) + '\\n')\n"
        "            status_out = 'SAVED_JSON_API_FOR_OFFLINE_PARSE'\n"
        "        elif url.lower().split('?')[0].endswith('.js') or 'javascript' in ct:\n"
        "            sha = sha256_bytes(body)\n"
        "            fp = WORK / 'raw_js' / f'{sha[:32]}.js'\n"
        "            fp.write_bytes(body)\n"
        "            saved_raw_path = str(fp)\n"
        "            status_out = 'SAVED_STATIC_JS_FOR_ENDPOINT_READ'\n"
        "        else:\n"
        "            # HTML content: block WAF pages immediately\n",
    )

    P.write_text(s, encoding="utf-8", newline="\n")
    compile(s, str(P), "exec")
    print("STATS POST API PATCH OK, lines:", len(s.splitlines()))


if __name__ == "__main__":
    main()
