"""Post-patch canonicalization & http->https upgrade on generated official_global_collector_lab_p92.py."""
from pathlib import Path

P = Path(__file__).resolve().parent / "official_global_collector_lab_p92.py"


def rep(s: str, old: str, new: str) -> str:
    cnt = s.count(old)
    assert cnt == 1, f"anchor count {cnt} != 1: {old[:110]!r}"
    return s.replace(old, new, 1)


def main():
    s = P.read_text(encoding="utf-8")
    if "def canonicalize_url(" in s:
        print("Already patched canonicalization")
        return

    s = rep(
        s,
        "\ndef atomic_write_text(path: Path, text: str) -> None:\n",
        "\ndef canonicalize_url(u: str, https_hosts: set | None = None) -> str:\n"
        "    try:\n"
        "        u = urllib.parse.urldefrag(str(u or '').strip())[0]\n"
        "        p = urllib.parse.urlsplit(u)\n"
        "        if not p.hostname:\n"
        "            return u\n"
        "        scheme = (p.scheme or 'http').lower()\n"
        "        host = p.hostname.lower()\n"
        "        try:\n"
        "            port = p.port\n"
        "        except ValueError:\n"
        "            return u\n"
        "        if https_hosts and scheme == 'http' and host in https_hosts:\n"
        "            scheme = 'https'\n"
        "            if port == 80:\n"
        "                port = None\n"
        "        netloc = host if (port is None or (scheme == 'https' and port == 443) or (scheme == 'http' and port == 80)) else f'{host}:{port}'\n"
        "        path = p.path or '/'\n"
        "        return urllib.parse.urlunsplit((scheme, netloc, path, p.query, ''))\n"
        "    except Exception:\n"
        "        return str(u or '')\n\n"
        "\ndef atomic_write_text(path: Path, text: str) -> None:\n",
    )

    s = rep(
        s,
        "\n        # Reset orphaned RUNNING rows from prior crash to PENDING (attempts already preserved; still fetch once)\n",
        "\n        self._https_hosts = set(json.loads(self.get_meta('https_upgrade_hosts', '[]') or '[]'))\n"
        "        # Reset orphaned RUNNING rows from prior crash to PENDING (attempts already preserved; still fetch once)\n",
    )

    # StateDB.enqueue canonicalize before url_allowed
    s = rep(
        s,
        "\n    def enqueue(self, url: str, kind: str, depth: int, priority: float, city_ids: list[str], added_at: str) -> bool:\n        if not url_allowed(url):\n            return False\n",
        "\n    def enqueue(self, url: str, kind: str, depth: int, priority: float, city_ids: list[str], added_at: str) -> bool:\n"
        "        url = canonicalize_url(url, getattr(self, '_https_hosts', None))\n"
        "        if not url_allowed(url):\n            return False\n",
    )

    # GlobalCollector.__init__ https_hosts + done_canon_urls + startup canonical duplicate PENDING cleanup
    s = rep(
        s,
        "\n        self.HostBlockedNowExc = HostBlockedNow\n        self._sched_turn = 0\n        self.msg_ext = MSG_MOD.MessageExtension(db.con, WORK, self.city_meta)\n",
        "\n        self.HostBlockedNowExc = HostBlockedNow\n"
        "        self._sched_turn = 0\n"
        "        self.https_hosts = set(getattr(db, '_https_hosts', set()))\n"
        "        self.msg_ext = MSG_MOD.MessageExtension(db.con, WORK, self.city_meta)\n"
        "        self.done_canon_urls = set()\n"
        "        for (u, fu) in db.con.execute(\"SELECT url, final_url FROM queue WHERE status LIKE 'DONE%'\").fetchall():\n"
        "            self.done_canon_urls.add(canonicalize_url(u, self.https_hosts))\n"
        "            if fu:\n"
        "                self.done_canon_urls.add(canonicalize_url(fu, self.https_hosts))\n"
        "        dup_n = 0\n"
        "        for (u,) in db.con.execute(\"SELECT url FROM queue WHERE status='PENDING'\").fetchall():\n"
        "            if canonicalize_url(u, self.https_hosts) in self.done_canon_urls:\n"
        "                db.con.execute(\"UPDATE queue SET status='SKIPPED_CANONICAL_ALREADY_DONE', note='canonical URL already DONE' WHERE url=? AND status='PENDING'\", (u,))\n"
        "                dup_n += 1\n"
        "        db.con.commit()\n"
        "        print(json.dumps({'startup_canonical_dedup_skipped': dup_n, 'done_canon_urls': len(self.done_canon_urls)}, ensure_ascii=False), flush=True)\n",
    )

    # get_with_redirects canonicalize cur and redirect location + persist https upgrade
    s = rep(
        s,
        "\n        method = (method or \"GET\").upper()\n        cur = url\n        hops = 0\n",
        "\n        method = (method or \"GET\").upper()\n        cur = canonicalize_url(url, self.https_hosts)\n        hops = 0\n",
    )
    s = rep(
        s,
        "\n            if r[\"status\"] in (301, 302, 303, 307, 308) and r[\"headers\"].get(\"location\"):\n                loc = urllib.parse.urljoin(cur, r[\"headers\"][\"location\"])\n",
        "\n            if r[\"status\"] in (301, 302, 303, 307, 308) and r[\"headers\"].get(\"location\"):\n"
        "                loc = urllib.parse.urljoin(cur, r[\"headers\"][\"location\"])\n"
        "                loc_can = canonicalize_url(loc, self.https_hosts)\n"
        "                p_old = urllib.parse.urlsplit(cur)\n"
        "                p_new = urllib.parse.urlsplit(loc_can)\n"
        "                if p_old.scheme == 'http' and p_new.scheme == 'https' and (p_old.hostname or '').lower() == (p_new.hostname or '').lower():\n"
        "                    hh = (p_old.hostname or '').lower()\n"
        "                    if hh not in self.https_hosts:\n"
        "                        self.https_hosts.add(hh)\n"
        "                        try:\n"
        "                            self.db.con.execute(\"INSERT OR REPLACE INTO meta(k,v) VALUES ('https_upgrade_hosts', ?)\", (json.dumps(sorted(self.https_hosts)),))\n"
        "                            self.db.con.commit()\n"
        "                            self.db._https_hosts = set(self.https_hosts)\n"
        "                        except Exception:\n"
        "                            pass\n"
        "                loc = loc_can\n",
    )

    # process_one stats branch skip canonical-already-done before marking RUNNING (after message branch)
    s = rep(
        s,
        "\n        url = row[\"url\"]\n        kind = row[\"kind\"]\n        depth = int(row[\"depth\"])\n",
        "\n        url = row[\"url\"]\n"
        "        if canonicalize_url(url, self.https_hosts) in self.done_canon_urls:\n"
        "            self.db.con.execute(\"UPDATE queue SET status='SKIPPED_CANONICAL_ALREADY_DONE', note='canonical already DONE' WHERE url=? AND status='PENDING'\", (url,))\n"
        "            self.db.con.commit()\n"
        "            return True\n"
        "        kind = row[\"kind\"]\n"
        "        depth = int(row[\"depth\"])\n",
    )

    # record done canonical on stats completion update
    s = rep(
        s,
        "\n            (status_out, status, now_iso, note[:400], final_url, saved_raw_path or None, url),\n        )\n        self.db.con.commit()\n",
        "\n            (status_out, status, now_iso, note[:400], final_url, saved_raw_path or None, url),\n        )\n        self.db.con.commit()\n"
        "        if str(status_out).startswith('DONE'):\n"
        "            self.done_canon_urls.add(canonicalize_url(url, self.https_hosts))\n"
        "            if final_url:\n"
        "                self.done_canon_urls.add(canonicalize_url(final_url, self.https_hosts))\n",
    )

    # Also canonicalize robots key URL scheme via https upgrade in check_robots_allowed so https robots cache shared
    s = rep(
        s,
        "    def check_robots_allowed(self, url: str) -> tuple[bool, str]:\n        p = urllib.parse.urlparse(url)\n",
        "    def check_robots_allowed(self, url: str) -> tuple[bool, str]:\n        url = canonicalize_url(url, self.https_hosts)\n        p = urllib.parse.urlparse(url)\n",
    )

    P.write_text(s, encoding="utf-8", newline="\n")
    compile(s, str(P), "exec")
    print("CANONICAL PATCH OK, lines:", len(s.splitlines()))


if __name__ == "__main__":
    main()
