"""Monthly update loop: check -> import -> clean/dedupe -> quality -> warehouse
-> classification hook -> aggregate statistics -> candidate report.

Runs only against the isolated candidate warehouse. The formal fact table and
the production API are never modified. Reruns are idempotent by file SHA-256.
"""
from __future__ import annotations

import csv
import glob
import json
import os
import subprocess
import uuid
from datetime import datetime
from pathlib import Path
from typing import Any, Mapping

import pyarrow as pa
import pyarrow.parquet as pq

from .aggregates import aggregate_summary, commit_aggregates, import_aggregate_file
from .checkpoints import CheckpointStore
from .importers import file_sha256, import_file
from .models import AggregateSourceSpec, ImportSourceSpec, JobStatus, UpdateStats
from .warehouse import CandidateWarehouse


def _now() -> str:
    return datetime.now().astimezone().isoformat()


class MonthlyPipeline:
    def __init__(self, runtime: Path, warehouse_root: Path | None = None,
                 historical_index: Path | None = None):
        self.runtime = Path(runtime)
        self.runtime.mkdir(parents=True, exist_ok=True)
        self.log_dir = self.runtime / "logs"
        self.report_dir = self.runtime / "reports"
        self.log_dir.mkdir(parents=True, exist_ok=True)
        self.report_dir.mkdir(parents=True, exist_ok=True)
        self.checkpoints = CheckpointStore(self.runtime / "checkpoints")
        from .warehouse import HistoricalIndex
        historical = HistoricalIndex(historical_index) if historical_index and Path(historical_index).exists() else None
        self.warehouse = CandidateWarehouse(warehouse_root or (self.runtime / "candidate_warehouse"), historical)
        self.state_path = self.runtime / "pipeline_state.json"
        self.heartbeat_path = self.runtime / "heartbeat.json"

    # ------------------------------------------------------------------ state
    def state(self) -> dict[str, Any]:
        if not self.state_path.exists():
            return {"schema_version": 1, "last_run": None, "last_run_status": None,
                    "last_success_at": None, "last_collected_at": None,
                    "last_data_date": None, "last_stats_at": None,
                    "last_failure_at": None, "last_failure_reason": None,
                    "last_release": None, "runs": []}
        return json.loads(self.state_path.read_text(encoding="utf-8"))

    def _save_state(self, **updates: Any) -> None:
        state = self.state()
        state.update(updates)
        state["updated_at"] = _now()
        state["runs"] = (state.get("runs") or [])[-19:]
        payload = json.dumps(state, ensure_ascii=False, indent=2, sort_keys=True)
        temp = self.state_path.with_suffix(".tmp")
        temp.write_text(payload, encoding="utf-8")
        os.replace(temp, self.state_path)

    def _heartbeat(self, run_id: str, stage: str, **extra: Any) -> None:
        payload = {"run_id": run_id, "stage": stage, "updated_at": _now(), **extra}
        temp = self.heartbeat_path.with_suffix(".tmp")
        temp.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
        os.replace(temp, self.heartbeat_path)

    def _event(self, run_id: str, event: str, **details: Any) -> None:
        with (self.log_dir / f"{run_id}.jsonl").open("a", encoding="utf-8") as handle:
            handle.write(json.dumps({"timestamp": _now(), "run_id": run_id, "event": event,
                                     **details}, ensure_ascii=False, sort_keys=True) + "\n")

    # ------------------------------------------------------------------ run
    def run(self, *, import_specs: Mapping[str, ImportSourceSpec],
            aggregate_specs: Mapping[str, AggregateSourceSpec] | None = None,
            drop_root: Path, run_id: str | None = None, source_ids: list[str] | None = None,
            classifier_cmd: str | None = None, abort_after_rows: int | None = None,
            force_stats: bool = False) -> dict[str, Any]:
        run_id = run_id or f"run-{datetime.now().strftime('%Y%m%dT%H%M%S')}-{uuid.uuid4().hex[:6]}"
        started = _now()
        totals = UpdateStats()
        file_results: list[dict[str, Any]] = []
        aggregate_results: list[dict[str, Any]] = []
        failures: list[dict[str, Any]] = []
        any_commit = False
        any_rejected = False
        any_interrupted = False
        self._event(run_id, "RUN_STARTED", mode="monthly", drop_root=str(drop_root))
        self._heartbeat(run_id, "source_check")

        selected = [spec for spec in import_specs.values()
                    if spec.enabled and (not source_ids or spec.source_id in source_ids)]
        blocked_sources = [spec.source_id for spec in import_specs.values()
                           if not spec.enabled and (not source_ids or spec.source_id in source_ids)]
        for source_id in blocked_sources:
            self._event(run_id, "SOURCE_BLOCKED", source_id=source_id, reason="disabled; authorization basis required")

        for spec in selected:
            spec.require_authorized()
            files = self._discover_files(spec, drop_root)
            self._event(run_id, "SOURCE_CHECK", source_id=spec.source_id, files=len(files))
            for path in files:
                totals.files_seen += 1
                sha = file_sha256(path)
                batch_id = f"batch-{sha[:16]}"
                manifest = self.warehouse.dirs["bronze"] / spec.source_id.replace(":", "__") / batch_id / "manifest.json"
                if manifest.exists():
                    totals.files_skipped += 1
                    file_results.append({"source_id": spec.source_id, "file": path.name,
                                         "batch_id": batch_id, "status": "NOOP_ALREADY_COMMITTED"})
                    self._event(run_id, "FILE_NOOP", source_id=spec.source_id, batch_id=batch_id)
                    continue
                self._heartbeat(run_id, "import", source_id=spec.source_id, file=path.name)
                checkpoint_state = self.checkpoints.load(spec.source_id)
                try:
                    result = import_file(path, spec, batch_id=batch_id, collected_at=started,
                                         checkpoint=checkpoint_state, abort_after_rows=abort_after_rows)
                except Exception as exc:
                    failures.append({"source_id": spec.source_id, "file": path.name,
                                     "stage": "parse", "error": type(exc).__name__})
                    self._event(run_id, "FILE_FAILED", source_id=spec.source_id, file=path.name,
                                stage="parse", error=type(exc).__name__)
                    continue
                totals.raw_records += len(result.records) + len(result.quarantine)
                totals.quarantined += len(result.quarantine)
                totals.privacy_filtered += result.privacy_filtered
                self.warehouse.quarantine(run_id, result.quarantine)
                if result.interrupted:
                    any_interrupted = True
                    file_results.append({"source_id": spec.source_id, "file": path.name,
                                         "batch_id": batch_id, "status": "INTERRUPTED",
                                         "resume_from_row": int(checkpoint_state.get("streams", {}).get(
                                             f"file:{sha}", {}).get("rows_done", 0))})
                    self._event(run_id, "FILE_INTERRUPTED", source_id=spec.source_id, file=path.name)
                    continue
                anomaly_rate = len(result.quarantine) / max(1, len(result.quarantine) + len(result.records))
                quality_ok = (len(result.records) >= spec.expected_min_rows
                              and anomaly_rate <= spec.max_anomaly_rate)
                if not quality_ok:
                    any_rejected = True
                    file_results.append({"source_id": spec.source_id, "file": path.name,
                                         "batch_id": batch_id, "status": "QUALITY_REJECTED",
                                         "anomaly_rate": round(anomaly_rate, 4),
                                         "valid": len(result.records),
                                         "quarantined": len(result.quarantine)})
                    self._event(run_id, "FILE_QUALITY_REJECTED", source_id=spec.source_id,
                                file=path.name, anomaly_rate=anomaly_rate)
                    continue
                try:
                    commit = self.warehouse.commit_batch(
                        batch_id=batch_id, source_id=spec.source_id, records=result.records,
                        raw_path=path, raw_sha=sha, run_id=run_id,
                        release_note=f"monthly import {path.name}")
                except Exception as exc:
                    failures.append({"source_id": spec.source_id, "file": path.name,
                                     "stage": "commit", "error": type(exc).__name__})
                    self._event(run_id, "COMMIT_FAILED", source_id=spec.source_id, file=path.name,
                                error=type(exc).__name__)
                    continue
                any_commit = any_commit or commit.get("status") == JobStatus.SUCCEEDED.value
                totals.files_imported += 1
                totals.valid_records += len(result.records)
                stats = commit.get("stats", {})
                for field in ("duplicate_records", "new_unique", "updated_existing",
                              "reply_updates", "duplicate_content"):
                    setattr(totals, field, getattr(totals, field) + int(stats.get(field, 0)))
                file_results.append({"source_id": spec.source_id, "file": path.name,
                                     "batch_id": batch_id, "txn_id": commit.get("txn_id"),
                                     "release_id": commit.get("release_id"),
                                     "status": commit.get("status"), "stats": stats,
                                     "rows_done": result.rows_done,
                                     "file_sha256": sha})
                self.checkpoints.merge_stream(spec.source_id, f"file:{sha}", {
                    "rows_done": result.rows_done, "status": "COMPLETE",
                    "batch_id": batch_id, "completed_at": _now(), "file": path.name})
                self._event(run_id, "FILE_COMMITTED", source_id=spec.source_id,
                            batch_id=batch_id, status=commit.get("status"), stats=stats)

        # ------------------------------------------------ aggregate statistics
        aggregates_committed = False
        for spec in (aggregate_specs or {}).values():
            if not spec.enabled or (source_ids and spec.source_id not in source_ids):
                continue
            files = self._discover_files(spec, drop_root)
            for path in files:
                self._heartbeat(run_id, "aggregates", source_id=spec.source_id, file=path.name)
                try:
                    parsed = import_aggregate_file(
                        path, source_id=spec.source_id, region_column=spec.region_column,
                        period_column=spec.period_column, metric_column=spec.metric_column,
                        value_column=spec.value_column)
                    committed = commit_aggregates(
                        self.warehouse.root, batch_id=parsed["batch_id"], source_id=spec.source_id,
                        rows=parsed["rows"], raw_path=path, raw_sha=parsed["file_sha256"])
                    aggregate_results.append({"source_id": spec.source_id, "file": path.name,
                                              "batch_id": parsed["batch_id"], "status": committed["status"],
                                              "rows": len(parsed["rows"]), "errors": len(parsed["errors"])})
                    aggregates_committed = aggregates_committed or committed["status"] == "SUCCEEDED"
                    self._event(run_id, "AGGREGATE_COMMITTED", source_id=spec.source_id,
                                batch_id=parsed["batch_id"], rows=len(parsed["rows"]))
                except Exception as exc:
                    failures.append({"source_id": spec.source_id, "file": path.name,
                                     "stage": "aggregate", "error": type(exc).__name__})
                    self._event(run_id, "AGGREGATE_FAILED", source_id=spec.source_id,
                                file=path.name, error=type(exc).__name__)

        # ------------------------------------------------ classification hook
        classification = {"status": "SKIPPED_NOT_CONFIGURED"}
        if classifier_cmd:
            self._heartbeat(run_id, "classification")
            classification = self._run_classifier(classifier_cmd, run_id)
            self._event(run_id, "CLASSIFICATION", **classification)

        # ------------------------------------------------------ gold + report
        warehouse_stats = self.warehouse.index_stats()
        aggregate_stats = aggregate_summary(self.warehouse.root)
        status = JobStatus.SUCCEEDED
        if any_interrupted:
            status = JobStatus.PARTIAL
        if any_rejected:
            status = JobStatus.PARTIAL if any_commit else JobStatus.QUALITY_REJECTED
        if failures and not any_commit:
            status = JobStatus.FAILED
        elif failures:
            status = JobStatus.PARTIAL
        if not any_commit and not aggregates_committed and not failures and not any_rejected and not any_interrupted:
            status = JobStatus.NOOP

        report = None
        gold = None
        if status != JobStatus.NOOP or force_stats:
            self._heartbeat(run_id, "gold")
            gold = self._write_gold(run_id)
            report = self._write_report(run_id, status, totals, file_results,
                                        aggregate_results, failures, warehouse_stats,
                                        aggregate_stats, classification, blocked_sources)
        finished = _now()
        state = self.state()
        run_entry = {"run_id": run_id, "status": status.value, "started_at": started,
                     "finished_at": finished, "stats": totals.as_dict(),
                     "report": str(report) if report else None}
        updates: dict[str, Any] = {"last_run": run_id, "last_run_status": status.value,
                                   "last_failure_reason": None}
        updates["runs"] = (state.get("runs") or []) + [run_entry]
        if status in (JobStatus.SUCCEEDED, JobStatus.PARTIAL):
            updates["last_success_at"] = finished if status == JobStatus.SUCCEEDED else state.get("last_success_at")
            updates["last_collected_at"] = finished
            if warehouse_stats.get("max_message_date"):
                updates["last_data_date"] = warehouse_stats["max_message_date"]
            updates["last_stats_at"] = finished
            updates["last_release"] = self.warehouse.state().get("last_good_release")
        elif status == JobStatus.FAILED:
            updates["last_failure_at"] = finished
            updates["last_failure_reason"] = failures[0] if failures else "unknown"
        self._save_state(**updates)
        self._heartbeat(run_id, "done", status=status.value)
        self._event(run_id, "RUN_FINISHED", status=status.value, stats=totals.as_dict())
        return {"run_id": run_id, "status": status.value, "stats": totals.as_dict(),
                "files": file_results, "aggregates": aggregate_results,
                "failures": failures, "classification": classification,
                "warehouse": warehouse_stats, "aggregate_table": aggregate_stats,
                "report": str(report) if report else None, "started_at": started,
                "finished_at": finished}

    # ------------------------------------------------------------------ helpers
    def _discover_files(self, spec: Any, drop_root: Path) -> list[Path]:
        pattern = spec.drop_glob
        candidate = Path(pattern)
        if candidate.is_absolute():
            matches = glob.glob(pattern, recursive=True)
        else:
            matches = glob.glob(str(Path(drop_root) / pattern), recursive=True)
        return sorted(Path(item) for item in matches if Path(item).is_file())

    def _run_classifier(self, command: str, run_id: str) -> dict[str, Any]:
        index_path = self.warehouse.index_path
        if not index_path.exists():
            return {"status": "SKIPPED_NO_RECORDS"}
        output_dir = self.runtime / "classification" / run_id
        output_dir.mkdir(parents=True, exist_ok=True)
        input_path = output_dir / "input.parquet"
        table = pq.read_table(index_path, columns=["record_key", "city", "message_date"])
        pq.write_table(table, input_path)
        output_path = output_dir / "predictions.parquet"
        rendered = command.format(input=str(input_path), output=str(output_path), run_id=run_id)
        env = {**os.environ, "PYTHONIOENCODING": "utf-8"}
        completed = subprocess.run(rendered, shell=True, capture_output=True, text=True,
                                   encoding="utf-8", errors="replace", env=env)
        (output_dir / "classifier.stdout").write_text(completed.stdout or "", encoding="utf-8")
        (output_dir / "classifier.stderr").write_text(completed.stderr or "", encoding="utf-8")
        return {"status": "SUCCEEDED" if completed.returncode == 0 else "FAILED",
                "returncode": completed.returncode, "output": str(output_path),
                "note": "candidate classification only; not published"}

    def _write_gold(self, run_id: str) -> dict[str, Any]:
        rows = self.warehouse.coverage_by_city()
        gold_dir = self.warehouse.root / "gold"
        gold_dir.mkdir(parents=True, exist_ok=True)
        parquet_path = gold_dir / f"coverage_by_city_{run_id}.parquet"
        if rows:
            pq.write_table(pa.Table.from_pylist(rows), parquet_path, compression="zstd")
        csv_path = self.report_dir / f"coverage_by_city_{run_id}.csv"
        with csv_path.open("w", encoding="utf-8-sig", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=["city", "source_id", "records", "min_date", "max_date"])
            writer.writeheader()
            writer.writerows(rows)
        index_alias = self.warehouse.root / "gold" / "coverage_by_city.parquet"
        if rows:
            os.replace(parquet_path, index_alias)
            parquet_path = index_alias
        return {"path": str(parquet_path), "cities": len({row["city"] for row in rows}), "rows": len(rows)}

    def _write_report(self, run_id: str, status: JobStatus, totals: UpdateStats,
                      files: list[dict[str, Any]], aggregates: list[dict[str, Any]],
                      failures: list[dict[str, Any]], warehouse: dict[str, Any],
                      aggregate_stats: dict[str, Any], classification: dict[str, Any],
                      blocked_sources: list[str]) -> Path:
        state = self.state()
        lines = [
            f"# Phase-8 月度更新候选报告（{run_id}）",
            "",
            f"- 运行状态：**{status.value}**",
            f"- 最近采集时间（本次运行）：{_now()}",
            f"- 最近数据日期（候选仓库最大留言日期）：{warehouse.get('max_message_date')}",
            f"- 最近统计生成时间：{_now()}",
            f"- 候选仓库索引记录：{warehouse.get('indexed')}，城市：{warehouse.get('cities')}",
            f"- 官方聚合表：{aggregate_stats.get('aggregate_rows')} 行（独立于留言计数）",
            "",
            "## 本次统计口径",
            "",
            f"- 实际获取原始记录数：{totals.raw_records}",
            f"- 有效记录数：{totals.valid_records}",
            f"- 重复记录数：{totals.duplicate_records}",
            f"- 新增唯一留言数：{totals.new_unique}",
            f"- 已有留言更新数：{totals.updated_existing}",
            f"- 回复更新数：{totals.reply_updates}",
            f"- 内容重复标记数：{totals.duplicate_content}",
            f"- 隐私过滤数：{totals.privacy_filtered}",
            f"- 异常隔离数：{totals.quarantined}",
            "",
            "## 文件明细",
            "",
        ]
        for item in files:
            lines.append(f"- {item['source_id']} / {item['file']}: {item['status']}"
                         + (f"（新增 {item['stats'].get('new_unique')}，更新 {item['stats'].get('updated_existing')}，"
                            f"回复刷新 {item['stats'].get('reply_updates')}）" if item.get("stats") else ""))
        if not files:
            lines.append("- 无新增文件")
        lines += ["", "## 官方聚合统计", ""]
        lines += [f"- {item['source_id']} / {item['file']}: {item['status']}，{item['rows']} 行"
                  for item in aggregates] or ["- 无新增聚合文件"]
        lines += ["", "## 候选分类", "", f"- 状态：{classification.get('status')}",
                  f"- 说明：{classification.get('note', '未配置分类器，不生成正式分类结果')}"]
        if failures:
            lines += ["", "## 失败与恢复", ""]
            lines += [f"- {item['source_id']} / {item['file']}（{item['stage']}）：{item['error']}"
                      for item in failures]
            lines.append("- 使用 `collection_cli.py recover` 清理未完成事务；重复运行可幂等续跑。")
        if blocked_sources:
            lines += ["", "## 授权受阻来源", ""]
            lines += [f"- {source}: 需要书面授权后启用" for source in blocked_sources]
        lines += ["", "## 版本保护", "",
                  f"- 当前候选发布：{state.get('last_release')}",
                  f"- 上次成功：{state.get('last_success_at')}",
                  "- 候选发布不可变；回滚通过 `collection_cli.py rollback --txn` 恢复上一索引。",
                  "- 本报告仅为候选统计，未发布、未写入正式 API 或业务平台。"]
        path = self.report_dir / f"UPDATE_REPORT_{run_id}.md"
        path.write_text("\n".join(lines), encoding="utf-8")
        return path

    def status(self) -> dict[str, Any]:
        heartbeat = json.loads(self.heartbeat_path.read_text(encoding="utf-8")) \
            if self.heartbeat_path.exists() else None
        return {"state": self.state(), "heartbeat": heartbeat,
                "warehouse": self.warehouse.index_stats(),
                "aggregates": aggregate_summary(self.warehouse.root)}
