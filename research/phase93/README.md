# RADS Phase 9.3 — AutoDL Persistent Continuous Collection & Data Closure

## Role split (effective 2026-12-23)
- **AutoDL** is the sole official online crawler & continuous-processing node (`/ssd` -> `/root/autodl-tmp/p93_persistent/ssd`, `/home/ubuntu/rads_phase90_code_v2` -> `/root/autodl-tmp/p93_persistent/home_ubuntu/rads_phase90_code_v2`).
- **Lab (`192.168.10.12`)**: `rads-p91-official-collector.service` and `rads-p92-msg-snapshot-exporter.service` stopped and `disable`d (`inactive`/`disabled`); offline drop worker stopped via `STOP_DROP_WORKER`. Lab assets preserved intact on `/ssd`. `sysstat-*` units untouched.
- **Tencent cloud (`118.89.164.11`)**: presentation and verified official data updates only. Frontend code, Web container, compose, taxonomy, `renderer.py` never modified.

## Daemons (independent supervisord 4.2.5 instance, all 6 programs autostart + autorestart)
Config & logs on persistent data disk: `/root/autodl-tmp/p93_persistent/supervisor/` (`stdout_logfile_maxbytes=20MB`, 3 backups, `CUDA_VISIBLE_DEVICES=""`).
Programs in `supervisor/supervisord.conf`:
1. `p93-official-collector` — `official_global_collector_lab.py` (unchanged, sha `792c10b2...`), `flock` single-instance, >=12.65s global wire interval (hard floor 12.5s), cross-restart pacing via SQLite `meta.last_wire_wall`, startup `RUNNING -> PENDING` recovery.
2. `p93-msg-snapshot-exporter` — `p92_snapshot_exporter_service.py` (10-min Parquet releases + atomic `msg_snapshots/current` swap, keep newest 12).
3. `p93-reply-refresh-scheduler` — `p93_reply_refresh_scheduler.py` + `p93_reply_refresh.py` (enqueues `msg_reply_refresh` rows for clean, non-historical, enriched records still lacking reply after >=24h; collector merges reply in place via 2-line `msg_reply_refresh -> msg_detail` mapping in `p92_message_collector.py` without incrementing new-candidate counters; `PENDING_ANNOTATION` / `statistics_eligible=False` unchanged).
4. `p93-run-status-reporter` — `p93_run_status_reporter.py` (writes `RUN_STATUS_DASHBOARD.json` every 300s + bounded `run_status_history.jsonl`).
5. `p93-authorized-drop-worker` — `collection.phase9.authorized_drop_worker` for authorized People.cn offline drop exports (zero network; `NATIONAL_PRIVACY_RULES` pinned to `/ssd/rads_phase92_code/configs/privacy_rules.yaml`).
6. `p93-backup-service` — `p93_backup_service.py` (6-hour online-consistent SQLite `backup()` to `/root/autodl-tmp/p93_persistent/backups/crawl_state/`, `quick_check` + row-count check + SHA256 manifest, keep newest 4, refuses writes when free disk <5 GiB).

Boot persistence: official hook `/etc/autodl.sh` (invoked by `/init/bin/customer.cmd.sh` at container boot) calls idempotent `start_p93_supervisor.sh`. `/etc/autodl.sh` is mode 0755 and syntax-checked (`bash -n`). Also respects `BLOCKED_REFUSED` sources and existing robots/WAF/TLS rules (never bypasses captcha, signature, robots, or TLS).

People.cn online note: public detail bodies are protected by `crypto-js` request signing + AliyunCaptcha on `/pro-dfbbs-front`. Per project red lines, `url_allowed` continues to refuse `people.com.cn`/`liuyan` online, and authorized offline drop channel is run persistently on AutoDL instead.

## Offline checks
- `python test_p93_modules_offline.py` (reply refresh idempotency, in-place merge, counters unchanged, dashboard fields)
- `python test_p93_backup_service.py` (backup floor guard, quick_check, rotation pruning)
- Original `p92_selftest_offline.py` against patched `p92_message_collector.py` (regression PASS).
