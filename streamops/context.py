"""Materialize timestamped operational evidence and deduplicated investigations."""

import json
import os
import re
import sqlite3
import time
from contextlib import contextmanager
from dataclasses import asdict, field
from pathlib import Path
from typing import Annotated, Literal
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field, model_validator
from pydantic.dataclasses import dataclass

SERVICE_PATTERN = r"^[a-z0-9][a-z0-9-]{0,63}$"
Service = Annotated[str, Field(pattern=SERVICE_PATTERN)]
EvidenceID = Annotated[str, Field(min_length=1, max_length=128)]
Count = Annotated[int, Field(ge=0, strict=True)]
Measurement = Annotated[float, Field(ge=0, allow_inf_nan=False, strict=True)]
WINDOW_SECONDS = 300
HISTORY_SECONDS = 3600
FRESHNESS_SECONDS = 15
COOLDOWN_SECONDS = 30
MAX_TOOL_ROWS = 20


@dataclass(frozen=True, config=ConfigDict(extra="forbid"))
class PartitionOffsets:
    partition: Count
    low: Count | None
    end: Count | None
    committed: Count | None
    lag: Count | None
    measurement: Annotated[str, Field(max_length=80)] = ""


@dataclass(frozen=True, config=ConfigDict(extra="forbid"))
class Event:
    id: EvidenceID
    service: Service
    timestamp: Annotated[float, Field(gt=0, allow_inf_nan=False, strict=True)]
    kind: Literal["metric", "deployment", "log"]
    lag: Count | None = None
    producer_rate: Measurement | None = None
    consumer_rate: Measurement | None = None
    processing_ms: Measurement | None = None
    version: Annotated[str, Field(max_length=80)] = ""
    message: Annotated[str, Field(max_length=500)] = ""
    source: Literal["measured", "synthetic"] = "synthetic"
    partition_offsets: Annotated[list[dict], Field(max_length=16)] = field(default_factory=list)

    @model_validator(mode="after")
    def check_payload(self):
        if self.kind == "deployment" and not self.version:
            raise ValueError("A deployment requires a version")
        if self.kind == "log" and not self.message:
            raise ValueError("A log requires a message")
        if self.kind != "metric" and self.source != "synthetic":
            raise ValueError("Supporting events must identify their synthetic source")
        for offsets in self.partition_offsets:
            PartitionOffsets(**offsets)
        return self


class Incident(BaseModel):
    id: str
    status: Literal["degraded", "recovered"]
    started_at: float
    start_evidence: EvidenceID
    recovered_at: float | None = None
    recovery_evidence: EvidenceID | None = None


class ContextSnapshot(BaseModel):
    service: Service
    as_of: float
    freshness: Literal["fresh", "stale", "missing", "unavailable"]
    age_seconds: float | None
    status: Literal["unknown", "healthy", "degraded", "investigating", "recovered"]
    latest_metric: Event | None
    metric_window: dict
    recent_events: list[Event]
    latest_deployment: Event | None
    recent_errors: list[Event]
    incident: Incident | None
    last_event_timestamp: float | None
    last_processed_at: float | None


class ContextStore:
    def __init__(self, path: Path | str, *, readonly=False, lag_threshold=None,
                 recovery_threshold=None, consecutive=None, cooldown=COOLDOWN_SECONDS):
        self.path = Path(path).resolve()
        self.readonly = readonly
        self.lag_threshold = int(os.getenv("STREAMOPS_LAG_THRESHOLD", "25")) if lag_threshold is None else lag_threshold
        self.recovery_threshold = int(os.getenv("STREAMOPS_RECOVERY_THRESHOLD", "5")) if recovery_threshold is None else recovery_threshold
        self.consecutive = int(os.getenv("STREAMOPS_CONSECUTIVE_WINDOWS", "3")) if consecutive is None else consecutive
        self.cooldown = cooldown
        if not 0 <= self.recovery_threshold < self.lag_threshold or not 1 <= self.consecutive <= 20:
            raise ValueError("Configure recovery below degradation and consecutive windows between 1 and 20")
        if self.readonly:
            return
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.connect() as db:
            db.execute("PRAGMA journal_mode = WAL")
            db.executescript("""
                CREATE TABLE IF NOT EXISTS operational_events (
                    id TEXT PRIMARY KEY, service TEXT NOT NULL, timestamp REAL NOT NULL,
                    kind TEXT NOT NULL, payload TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS operational_by_service
                    ON operational_events (service, kind, timestamp);
                CREATE INDEX IF NOT EXISTS operational_by_time ON operational_events (timestamp);
                CREATE TABLE IF NOT EXISTS service_state (
                    service TEXT PRIMARY KEY, latest_metric TEXT, latest_deployment TEXT,
                    status TEXT NOT NULL DEFAULT 'unknown', consecutive_high INTEGER NOT NULL DEFAULT 0,
                    consecutive_low INTEGER NOT NULL DEFAULT 0, sampled_at REAL, processed_at REAL,
                    last_event_timestamp REAL
                );
                CREATE TABLE IF NOT EXISTS incidents (
                    id TEXT PRIMARY KEY, service TEXT NOT NULL, started_at REAL NOT NULL,
                    payload TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS incidents_by_service ON incidents (service, started_at);
                CREATE TABLE IF NOT EXISTS investigation_jobs (
                    trigger_id TEXT PRIMARY KEY, service TEXT NOT NULL, incident_id TEXT,
                    created_at REAL NOT NULL, trigger_kind TEXT NOT NULL,
                    context TEXT NOT NULL, result TEXT
                );
                CREATE INDEX IF NOT EXISTS jobs_by_service ON investigation_jobs (service, created_at);
            """)

    @contextmanager
    def connect(self):
        path = self.path.as_uri() + "?mode=ro" if self.readonly else self.path
        db = sqlite3.connect(path, uri=self.readonly, timeout=5)
        db.row_factory = sqlite3.Row
        try:
            with db:
                yield db
        finally:
            db.close()

    @staticmethod
    def _service(service):
        if not isinstance(service, str) or not re.fullmatch(SERVICE_PATTERN, service):
            raise ValueError("Invalid service identifier")
        return service

    def apply(self, event: Event, now: float | None = None):
        """Apply one validated event and atomically enqueue a transition investigation."""
        now = time.time() if now is None else now
        if event.timestamp > now + 5:
            raise ValueError("Event timestamp is ahead of the processor clock")
        if event.timestamp < now - HISTORY_SECONDS:
            return False
        payload = json.dumps(asdict(event))
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            inserted = db.execute(
                "INSERT OR IGNORE INTO operational_events VALUES (?, ?, ?, ?, ?)",
                (event.id, event.service, event.timestamp, event.kind, payload),
            )
            if not inserted.rowcount:
                return False
            db.execute("DELETE FROM operational_events WHERE timestamp < ?", (now - HISTORY_SECONDS,))
            db.execute(
                "DELETE FROM investigation_jobs WHERE result IS NOT NULL AND created_at < ?",
                (now - HISTORY_SECONDS,),
            )
            db.execute(
                "INSERT INTO service_state (service, last_event_timestamp, processed_at) VALUES (?, ?, ?) "
                "ON CONFLICT(service) DO UPDATE SET processed_at = excluded.processed_at, "
                "last_event_timestamp = max(service_state.last_event_timestamp, excluded.last_event_timestamp)",
                (event.service, event.timestamp, now),
            )
            state = self._state(db, event.service)
            if event.kind == "deployment" and self._newer(event, state["latest_deployment"]):
                db.execute("UPDATE service_state SET latest_deployment = ? WHERE service = ?", (payload, event.service))
            if event.kind != "metric" or not self._newer(event, state["latest_metric"]):
                return False
            return self._apply_metric(db, event, state, payload, now)

    @staticmethod
    def _state(db, service):
        return db.execute("SELECT * FROM service_state WHERE service = ?", (service,)).fetchone()

    @staticmethod
    def _newer(event, previous):
        if previous is None:
            return True
        old = json.loads(previous)
        return (event.timestamp, event.id) > (old["timestamp"], old["id"])

    def _apply_metric(self, db, event, state, payload, now):
        status = state["status"]
        fresh = now - event.timestamp <= FRESHNESS_SECONDS and event.lag is not None
        continuous = state["sampled_at"] is not None and 0 < event.timestamp - state["sampled_at"] <= FRESHNESS_SECONDS
        high = (state["consecutive_high"] if continuous else 0) + 1 if fresh and event.lag >= self.lag_threshold else 0
        low = (state["consecutive_low"] if continuous else 0) + 1 if fresh and event.lag <= self.recovery_threshold else 0
        current = self._incident(db, event.service)
        opened = None
        if high >= self.consecutive and status != "degraded":
            status = "degraded"
            opened = Incident(id=f"incident-{uuid4().hex[:12]}", status=status, started_at=event.timestamp,
                              start_evidence=event.id)
            self._save_incident(db, event.service, opened)
        elif low >= self.consecutive:
            if status == "degraded" and current is not None:
                status = "recovered"
                recovered = Incident(
                    id=current["id"], status=status, started_at=current["started_at"],
                    start_evidence=current["start_evidence"], recovered_at=event.timestamp,
                    recovery_evidence=event.id,
                )
                self._save_incident(db, event.service, recovered)
            elif status == "unknown":
                status = "healthy"
        db.execute(
            "UPDATE service_state SET latest_metric = ?, status = ?, consecutive_high = ?, "
            "consecutive_low = ?, sampled_at = ? WHERE service = ?",
            (payload, status, high, low, event.timestamp, event.service),
        )
        if opened is None:
            return False
        if self._has_pending(db, event.service) or self._on_cooldown(db, event.service, now):
            return False
        self._enqueue(db, event.id, event.service, opened.id, "anomaly", now)
        return True

    @staticmethod
    def _incident(db, service):
        row = db.execute(
            "SELECT payload FROM incidents WHERE service = ? ORDER BY started_at DESC LIMIT 1", (service,)
        ).fetchone()
        return json.loads(row["payload"]) if row else None

    @staticmethod
    def _save_incident(db, service, incident):
        db.execute(
            "INSERT INTO incidents VALUES (?, ?, ?, ?) ON CONFLICT(id) DO UPDATE SET payload = excluded.payload",
            (incident.id, service, incident.started_at, incident.model_dump_json()),
        )
        db.execute(
            "DELETE FROM incidents WHERE service = ? AND id NOT IN "
            "(SELECT id FROM incidents WHERE service = ? ORDER BY started_at DESC LIMIT ?)",
            (service, service, MAX_TOOL_ROWS),
        )

    @staticmethod
    def _aggregate(samples):
        ordered = list(reversed(samples))
        summary = {"sample_count": len(ordered), "lag_change": None}
        for key in ("lag", "producer_rate", "consumer_rate", "processing_ms"):
            known = [sample[key] for sample in ordered if sample[key] is not None]
            summary[f"{key}_mean"] = round(sum(known) / len(known), 2) if known else None
        lag = [sample["lag"] for sample in ordered if sample["lag"] is not None]
        if len(lag) >= 2:
            summary["lag_change"] = lag[-1] - lag[0]
        return summary

    @staticmethod
    def _events(db, service, now, kind=None, limit=MAX_TOOL_ROWS):
        query = ("SELECT payload FROM operational_events WHERE service = ? "
                 "AND timestamp BETWEEN ? AND ?")
        parameters = [service, now - WINDOW_SECONDS, now + 5]
        if kind is not None:
            query += " AND kind = ?"
            parameters.append(kind)
        query += " ORDER BY timestamp DESC, id DESC"
        if limit is not None:
            query += " LIMIT ?"
            parameters.append(limit)
        return [json.loads(row["payload"]) for row in db.execute(query, parameters)]

    def _context(self, db, service, now):
        state = self._state(db, service)
        latest = json.loads(state["latest_metric"]) if state and state["latest_metric"] else None
        deployment = json.loads(state["latest_deployment"]) if state and state["latest_deployment"] else None
        age = round(max(0, now - latest["timestamp"]), 3) if latest else None
        if latest is None:
            freshness = "missing"
        elif age > FRESHNESS_SECONDS:
            freshness = "stale"
        else:
            freshness = "unavailable" if latest["lag"] is None else "fresh"
        status = state["status"] if freshness == "fresh" else "unknown"
        incident = self._incident(db, service)
        if status == "degraded" and incident and self._has_pending(db, service, incident["id"]):
            status = "investigating"
        metrics = self._events(db, service, now, "metric", limit=None)
        return {
            "service": service,
            "as_of": now,
            "freshness": freshness,
            "age_seconds": age,
            "status": status,
            "latest_metric": latest,
            "metric_window": {
                "window_seconds": WINDOW_SECONDS,
                "summary": self._aggregate(metrics),
                "samples": list(reversed(metrics[:MAX_TOOL_ROWS])),
            },
            "recent_events": self._events(db, service, now),
            "latest_deployment": deployment,
            "recent_errors": self._events(db, service, now, "log"),
            "incident": incident,
            "last_event_timestamp": state["last_event_timestamp"] if state else None,
            "last_processed_at": state["processed_at"] if state else None,
        }

    def query(self, service, now=None):
        with self.connect() as db:
            db.execute("BEGIN")
            return self._context(db, self._service(service), time.time() if now is None else now)

    def evidence(self, service, kind, limit=10, now=None):
        """Read a bounded evidence window and its freshness in one SQLite snapshot."""
        if type(limit) is not int or not 1 <= limit <= MAX_TOOL_ROWS:
            raise ValueError("Use an evidence limit between 1 and 20")
        now = time.time() if now is None else now
        service = self._service(service)
        with self.connect() as db:
            db.execute("BEGIN")
            context = self._context(db, service, now)
            if kind == "incidents":
                rows = db.execute(
                    "SELECT payload FROM incidents WHERE service = ? ORDER BY started_at DESC LIMIT ?",
                    (service, limit),
                )
                items = [json.loads(row["payload"]) | {"source": "derived"} for row in rows]
            elif kind in ("log", "deployment"):
                items = self._events(db, service, now, kind, limit)
            else:
                raise ValueError("Unknown evidence kind")
        return {
            "service": service, "as_of": now, "freshness": context["freshness"],
            "age_seconds": context["age_seconds"], "items": items, "missing": not items,
            "window_seconds": None if kind == "incidents" else WINDOW_SECONDS,
        }

    @staticmethod
    def _has_pending(db, service, incident_id=None):
        query = "SELECT 1 FROM investigation_jobs WHERE service = ? AND result IS NULL"
        parameters = [service]
        if incident_id is not None:
            query += " AND incident_id = ?"
            parameters.append(incident_id)
        return db.execute(query + " LIMIT 1", parameters).fetchone() is not None

    def _on_cooldown(self, db, service, now):
        return db.execute(
            "SELECT 1 FROM investigation_jobs WHERE service = ? AND trigger_kind = 'anomaly' "
            "AND created_at > ? LIMIT 1", (service, now - self.cooldown)
        ).fetchone() is not None

    def _enqueue(self, db, trigger_id, service, incident_id, kind, now):
        context = self._context(db, service, now)
        db.execute(
            "INSERT INTO investigation_jobs VALUES (?, ?, ?, ?, ?, ?, NULL)",
            (trigger_id, service, incident_id, now, kind, json.dumps(context)),
        )

    def request_investigation(self, service, now=None):
        service = self._service(service)
        now = time.time() if now is None else now
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            if self._has_pending(db, service):
                return None
            incident = self._incident(db, service)
            trigger_id = f"manual-{uuid4().hex}"
            self._enqueue(db, trigger_id, service, incident["id"] if incident else None, "manual", now)
            return trigger_id

    def pending(self):
        with self.connect() as db:
            row = db.execute(
                "SELECT trigger_id, context FROM investigation_jobs WHERE result IS NULL ORDER BY rowid LIMIT 1"
            ).fetchone()
            return (row["trigger_id"], json.loads(row["context"])) if row else None

    def investigations(self, service, limit=10):
        service = self._service(service)
        if type(limit) is not int or not 1 <= limit <= MAX_TOOL_ROWS:
            raise ValueError("Use an investigation limit between 1 and 20")
        with self.connect() as db:
            rows = db.execute(
                "SELECT * FROM investigation_jobs WHERE service = ? ORDER BY created_at DESC, rowid DESC LIMIT ?",
                (service, limit),
            )
            return [
                dict(row) | {
                    "context": json.loads(row["context"]),
                    "result": json.loads(row["result"]) if row["result"] is not None else None,
                }
                for row in rows
            ]

    def complete(self, trigger_id, result):
        payload = json.dumps(json.loads(result) if isinstance(result, str) else result)
        with self.connect() as db:
            db.execute(
                "UPDATE investigation_jobs SET result = ? WHERE trigger_id = ? AND result IS NULL",
                (payload, trigger_id),
            )

    def reset(self):
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            for table in ("operational_events", "service_state", "incidents", "investigation_jobs"):
                db.execute(f"DELETE FROM {table}")
