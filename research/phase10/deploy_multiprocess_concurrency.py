import hashlib, os, re, shutil, sqlite3, subprocess, time

DST = "/ssd/rads_phase91/deep_code"
SBX = "/tmp/p10_sbx_mw"
BK = os.path.join(DST, f"backups_multiworker_{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}")
os.makedirs(BK, exist_ok=True)

exp_sha = {
    "official_global_collector_lab.py": "fa1a29920838892339378fa36e1437dd76801f62ed28f98da8c8cc9fe54caecf",
    "p94_scheduler_core.py": "a93f0a89673f55e9c3014aea3c0b19475cb765b831eb77b16c534b043176fefd",
}

for f, exp in exp_sha.items():
    sb = open(os.path.join(SBX, f), "rb").read()
    assert hashlib.sha256(sb).hexdigest() == exp, f"sandbox sha mismatch {f}"
    shutil.copy2(os.path.join(DST, f), os.path.join(BK, f))

for f in exp_sha:
    tmp_p = os.path.join(DST, "." + f + ".mw_tmp")
    with open(tmp_p, "wb") as fh:
        fh.write(open(os.path.join(SBX, f), "rb").read())
        fh.flush()
        os.fsync(fh.fileno())
    os.chmod(tmp_p, 0o644)
    os.replace(tmp_p, os.path.join(DST, f))

for f, exp in exp_sha.items():
    got = hashlib.sha256(open(os.path.join(DST, f), "rb").read()).hexdigest()
    assert got == exp, f"deployed sha mismatch {f}: {got}"

import py_compile
for f in exp_sha:
    py_compile.compile(os.path.join(DST, f), cfile=os.path.join(SBX, f + ".mw.pyc"), doraise=True)

# Policy file (hot-reloaded every 3s by workers without restart)
policy = {
    "min_interval_s": 0.4,
    "per_host_min_gap_s": 4.0,
    "worker_count": 16,
    "note": "User explicitly requested maximum speed multi-concurrency 2026-12-26; 16 workers, hostname MD5 shard + atomic PENDING->RUNNING claim; cross-process per-host slot reservation >=4s; hot reload every 3s; TLS/robots/WAF fail-closed unchanged.",
}
open(os.path.join(DST, "p10_concurrency_policy.json"), "w", encoding="utf-8").write(__import__("json").dumps(policy, ensure_ascii=False, indent=2))

# Measure baseline wire req in 15s BEFORE restart? Use last 60s http_audit average (historical baseline)
dbp = "/ssd/rads_phase91/online_crawl/crawl_state.sqlite"
con0 = sqlite3.connect(f"file:{dbp}?mode=ro", uri=True, timeout=30)
t_now0 = time.time()
base_req60 = con0.execute("SELECT COUNT(*) FROM http_audit WHERE ts_wall_start >= ?", (t_now0 - 60.0,)).fetchone()[0]
con0.close()
print("pre-switch http_audit last 60s requests:", base_req60, f"({base_req60/60.0:.2f} req/s)")

# Supervisor config update
scfg = "/root/autodl-tmp/p93_persistent/supervisor/supervisord.conf"
orig_conf = open(scfg, encoding="utf-8").read()
shutil.copy2(scfg, os.path.join(BK, "supervisord.conf.bak"))

m = re.search(r"\[program:p93-official-collector\]\n.*?(?=\n\[|\Z)", orig_conf, flags=re.S)
assert m, "primary collector section not found"
primary_block = m.group(0).strip("\n")

# Modify primary environment line (idempotent: strip prior P10_ vars then append)
lines = primary_block.splitlines()
new_lines = []
for ln in lines:
    if ln.startswith("environment="):
        parts = ln[len("environment="):]
        kv_pairs = re.findall(r'[A-Za-z0-9_]+="[^"]*"|[^,]+', parts)
        kv_pairs = [p for p in kv_pairs if not p.split("=", 1)[0] in ("P10_MULTI_WORKER", "P10_WORKER_ID", "P10_SHARD_IDX", "P10_SHARD_COUNT")]
        extra = ['P10_MULTI_WORKER="1"', 'P10_WORKER_ID="w00"', 'P10_SHARD_IDX="0"', 'P10_SHARD_COUNT="16"']
        ln = "environment=" + ",".join(kv_pairs + extra)
    new_lines.append(ln)
primary_block_new = "\n".join(new_lines)
conf_no_primary = orig_conf[:m.start()] + primary_block_new + orig_conf[m.end():]

# Strip any prior p10-cw-wXX blocks for clean idempotency
conf_clean = re.sub(r"\n\[program:p10-cw-w\d\d\]\n.*?(?=\n\[|\Z)", "", conf_no_primary, flags=re.S)

# Build 15 sibling worker blocks from primary_block_new
sibling_blocks = []
for i in range(1, 16):
    wid = f"w{i:02d}"
    sname = f"p10-cw-{wid}"
    bl = primary_block_new.splitlines()[1:]  # skip header line
    out_l = [f"[program:{sname}]"]
    for ln in bl:
        if ln.startswith("environment="):
            ln = re.sub(r'P10_WORKER_ID="[^"]*"', f'P10_WORKER_ID="{wid}"', ln)
            ln = re.sub(r'P10_SHARD_IDX="[^"]*"', f'P10_SHARD_IDX="{i}"', ln)
        elif ln.startswith("stdout_logfile="):
            ln = f"stdout_logfile=/root/autodl-tmp/p93_persistent/supervisor/logs/{sname}.out.log"
        elif ln.startswith("stderr_logfile="):
            ln = f"stderr_logfile=/root/autodl-tmp/p93_persistent/supervisor/logs/{sname}.err.log"
        out_l.append(ln)
    sibling_blocks.append("\n".join(out_l))

final_conf = conf_clean.rstrip("\n") + "\n\n" + "\n\n".join(sibling_blocks) + "\n"
assert final_conf.count("[program:p93-official-collector]") == 1
assert len(re.findall(r"\[program:p10-cw-w\d\d\]", final_conf)) == 15

sc = "/root/miniconda3/bin/supervisorctl"
cargs = [sc, "-c", scfg]
# Write new supervisor conf AFTER updating code & policy so new workers start with patched code
with open(scfg + ".mw_new", "w", encoding="utf-8") as f:
    f.write(final_conf)
os.replace(scfg + ".mw_new", scfg)

for sub in (["reread"], ["update"]):
    p = subprocess.run(cargs + sub, capture_output=True, text=True, timeout=180)
    print("supervisor", sub, "rc=", p.returncode, "out=", p.stdout.strip()[-800:], "err=", p.stderr.strip()[-300:])

# Restart scheduler once for new p94 stale RUNNING sweep
p_sc = subprocess.run(cargs + ["restart", "p93-reply-refresh-scheduler"], capture_output=True, text=True, timeout=120)
print("restart scheduler:", p_sc.returncode, p_sc.stdout.strip())

# Wait 30s for workers to ramp and measure real wire rate over 30s
time.sleep(12)
con = sqlite3.connect(f"file:{dbp}?mode=ro", uri=True, timeout=30)
s1 = time.time()
c1 = con.execute("SELECT COUNT(*) FROM http_audit WHERE ts_wall_start >= ?", (s1 - 10.0,)).fetchone()[0]
time.sleep(30.0)
s2 = time.time()
c2 = con.execute("SELECT COUNT(*) FROM http_audit WHERE ts_wall_start >= ?", (s1,)).fetchone()[0]
con.close()
print(f"POST-SWITCH wire throughput measured: {c2} http_audit rows in {s2-s1:.2f}s = {c2/(s2-s1):.2f} req/s ({c2/(s2-s1)*60:.0f} req/min); prior 10s count={c1} vs pre-switch baseline {base_req60}/min")

p_st = subprocess.run(cargs + ["status"], capture_output=True, text=True, timeout=60)
print("SUPERVISOR_STATUS:\n" + p_st.stdout)

# Sum worker RSS & cgroup memory
rss_sum = 0
p_rss = subprocess.run(["bash", "-lc", "ps -eo rss,args | grep 'official_global_collector_lab.py' | grep -v grep"], capture_output=True, text=True)
for line in p_rss.stdout.splitlines():
    try:
        rss_sum += int(line.split()[0])
    except Exception:
        pass
print(f"collector processes RSS sum: {rss_sum/1024/1024:.2f} GiB")
try:
    print("cgroup memory.current GiB:", round(int(open('/sys/fs/cgroup/memory.current').read().strip())/1e9, 2), "of max GiB:", round(int(open('/sys/fs/cgroup/memory.max').read().strip())/1e9, 2))
except Exception as e:
    print("cgroup read err:", e)
print("BACKUP_DIR:", BK)
