"""Offline lead lifecycle with separate SQLite workflow and sandbox provider stores."""
import hashlib
import json
import re
import sqlite3
import time
from contextlib import contextmanager
from pathlib import Path

STEPS = ("crm", "calendar")
MAX_ATTEMPTS = 3


class TransientFailure(Exception):
    pass


class PermanentFailure(Exception):
    pass


class ConflictError(ValueError):
    pass


def pack(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def fingerprint(value):
    return hashlib.sha256(pack(value).encode()).hexdigest()


@contextmanager
def connection(path):
    con = sqlite3.connect(path, timeout=10)
    con.row_factory = sqlite3.Row
    try:
        with con:
            yield con
    finally:
        con.close()


class Sandbox:
    """Idempotency contract lives at the provider, not at the workflow worker."""

    def __init__(self, path):
        self.path = path
        with connection(path) as con:
            con.executescript("""
                CREATE TABLE IF NOT EXISTS effects(
                    effect_key TEXT PRIMARY KEY, kind TEXT NOT NULL,
                    payload_hash TEXT NOT NULL, external_id TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS fault(
                    effect_key TEXT PRIMARY KEY, mode TEXT NOT NULL,
                    remaining INTEGER NOT NULL);
            """)

    def inject(self, key, mode, count=1):
        if mode not in {"before", "after", "permanent"} or count < 0:
            raise ValueError("invalid fault configuration")
        with connection(self.path) as con:
            con.execute("INSERT OR REPLACE INTO fault VALUES (?,?,?)", (key, mode, count))

    def send(self, key, kind, payload):
        digest = fingerprint(payload)
        mode = None
        external_id = f"{kind}_{hashlib.sha256(key.encode()).hexdigest()[:16]}"
        with connection(self.path) as con:
            con.execute("BEGIN IMMEDIATE")
            exists = con.execute("SELECT * FROM effects WHERE effect_key=?", (key,)).fetchone()
            if exists:
                if exists["payload_hash"] != digest or exists["kind"] != kind:
                    raise PermanentFailure("provider_idempotency_conflict")
                return exists["external_id"]
            fault = con.execute("SELECT * FROM fault WHERE effect_key=?", (key,)).fetchone()
            if fault and fault["remaining"] > 0:
                mode = fault["mode"]
                con.execute("UPDATE fault SET remaining=remaining-1 WHERE effect_key=?", (key,))
            if mode not in {"before", "permanent"}:
                con.execute("INSERT INTO effects VALUES (?,?,?,?)", (key, kind, digest, external_id))
        if mode == "permanent":
            raise PermanentFailure("simulated_validation_failure")
        if mode in {"before", "after"}:
            raise TransientFailure(f"simulated_timeout_{mode}_commit")
        return external_id

    def counts(self):
        with connection(self.path) as con:
            return {r["kind"]: r["total"] for r in con.execute(
                "SELECT kind,count(*) AS total FROM effects GROUP BY kind")}


class Workflow:
    def __init__(self, path, provider, clock=time.time, lease_seconds=30):
        self.path, self.provider, self.clock, self.lease_seconds = path, provider, clock, lease_seconds
        with connection(path) as con:
            con.executescript("""
                CREATE TABLE IF NOT EXISTS leads(
                    id INTEGER PRIMARY KEY, identity TEXT UNIQUE NOT NULL,
                    payload TEXT NOT NULL, created REAL NOT NULL,
                    first_touch REAL, crm_id TEXT, calendar_id TEXT,
                    status TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS intake(
                    id TEXT PRIMARY KEY, hash TEXT NOT NULL, lead_id INTEGER NOT NULL);
                CREATE TABLE IF NOT EXISTS jobs(
                    lead_id INTEGER NOT NULL, kind TEXT NOT NULL,
                    state TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0,
                    due REAL NOT NULL, generation INTEGER NOT NULL DEFAULT 0,
                    error TEXT, PRIMARY KEY(lead_id,kind));
                CREATE TABLE IF NOT EXISTS audit(
                    seq INTEGER PRIMARY KEY, at REAL NOT NULL, lead_id INTEGER NOT NULL,
                    event TEXT NOT NULL, detail TEXT NOT NULL);
            """)

    def _log(self, con, lead_id, event, **detail):
        con.execute("INSERT INTO audit(at,lead_id,event,detail) VALUES (?,?,?,?)",
                    (self.clock(), lead_id, event, pack(detail)))

    def ingest(self, event):
        expected = {"event_id", "email", "segment", "requested_slot", "channel"}
        if not isinstance(event, dict) or set(event) != expected or any(
            not isinstance(x, str) or not x.strip() or len(x) > 160 for x in event.values()
        ):
            raise ValueError("expected the five bounded string intake fields")
        data = {k: v.strip() for k, v in event.items()}
        data["email"] = data["email"].lower()
        # Deliberately prevent accidental ingestion of real customer data.
        if not re.fullmatch(r"[a-z0-9._+-]+@example\.com", data["email"]):
            raise ValueError("this offline sample accepts only synthetic @example.com addresses")
        if data["segment"] not in {"qualified", "needs_review"}:
            raise ValueError("unknown segment")
        digest = fingerprint(data)
        now = self.clock()
        with connection(self.path) as con:
            con.execute("BEGIN IMMEDIATE")
            op = con.execute("SELECT * FROM intake WHERE id=?", (data["event_id"],)).fetchone()
            if op:
                if op["hash"] != digest:
                    raise ConflictError("event_id reused with different input")
                return {"lead_id": op["lead_id"], "disposition": "repeat_event"}
            existing = con.execute("SELECT id FROM leads WHERE identity=?", (data["email"],)).fetchone()
            if existing:
                lead_id = existing["id"]
                disposition = "repeat_contact"
                self._log(con, lead_id, disposition, channel=data["channel"])
            else:
                disposition = "accepted"
                status = "queued" if data["segment"] == "qualified" else "review"
                lead_id = con.execute(
                    "INSERT INTO leads(identity,payload,created,status) VALUES (?,?,?,?)",
                    (data["email"], pack(data), now, status)).lastrowid
                if status == "queued":
                    con.execute("INSERT INTO jobs(lead_id,kind,state,due) VALUES (?,?,?,?)",
                                (lead_id, "crm", "pending", now))
                self._log(con, lead_id, "intake_accepted", channel=data["channel"], status=status)
            con.execute("INSERT INTO intake VALUES (?,?,?)", (data["event_id"], digest, lead_id))
            return {"lead_id": lead_id, "disposition": disposition}

    def approve(self, lead_id, actor, note):
        self._validate_operator(actor, note)
        with connection(self.path) as con:
            con.execute("BEGIN IMMEDIATE")
            n = con.execute("UPDATE leads SET status='queued' WHERE id=? AND status='review'", (lead_id,)).rowcount
            if not n:
                raise ValueError("lead is not in review")
            con.execute("INSERT INTO jobs(lead_id,kind,state,due) VALUES (?,?,?,?)",
                        (lead_id, "crm", "pending", self.clock()))
            self._log(con, lead_id, "review_approved", actor=actor, note=note)

    @staticmethod
    def _validate_operator(actor, note):
        if not all(isinstance(x, str) and 0 < len(x.strip()) <= 160 for x in (actor, note)):
            raise ValueError("actor and reason are required")

    def _claim(self):
        now = self.clock()
        with connection(self.path) as con:
            con.execute("BEGIN IMMEDIATE")
            row = con.execute("""
                SELECT jobs.*,leads.payload FROM jobs JOIN leads ON leads.id=jobs.lead_id
                 WHERE state IN ('pending','leased') AND due<=?
                 ORDER BY due,lead_id LIMIT 1
            """, (now,)).fetchone()
            if row is None:
                return None
            job = dict(row)
            job["attempts"] += 1
            job["generation"] += 1
            con.execute("""
                UPDATE jobs SET state='leased',attempts=?,generation=?,due=?
                WHERE lead_id=? AND kind=?
            """, (job["attempts"], job["generation"], now+self.lease_seconds, job["lead_id"], job["kind"]))
            self._log(con, job["lead_id"], "lease_reclaimed" if row["state"] == "leased" else "job_claimed",
                      kind=job["kind"], attempt=job["attempts"])
            return job

    def tick(self):
        job = self._claim()
        if not job:
            return False
        lead_id, kind = job["lead_id"], job["kind"]
        data = json.loads(job["payload"])
        payload = ({"email": data["email"], "channel": data["channel"]} if kind == "crm"
                   else {"email": data["email"], "slot": data["requested_slot"]})
        try:
            external_id = self.provider.send(f"{lead_id}:{kind}", kind, payload)
            error, permanent = None, False
        except (TransientFailure, PermanentFailure) as exc:
            external_id, error, permanent = None, str(exc), isinstance(exc, PermanentFailure)
        self._finish(job, external_id, error, permanent)
        return True

    def _finish(self, job, external_id, error, permanent):
        lead_id, kind, attempt = job["lead_id"], job["kind"], job["attempts"]
        with connection(self.path) as con:
            con.execute("BEGIN IMMEDIATE")
            row = con.execute("SELECT state,generation FROM jobs WHERE lead_id=? AND kind=?", (lead_id, kind)).fetchone()
            if row["state"] != "leased" or row["generation"] != job["generation"]:
                return  # expired worker cannot complete or overwrite a recovered lease
            if error is None:
                con.execute("UPDATE jobs SET state='done',error=NULL WHERE lead_id=? AND kind=?", (lead_id, kind))
                if kind == "crm":
                    con.execute("UPDATE leads SET crm_id=?,first_touch=? WHERE id=?", (external_id, self.clock(), lead_id))
                    con.execute("INSERT INTO jobs(lead_id,kind,state,due) VALUES (?,?,?,?)",
                                (lead_id, "calendar", "pending", self.clock()))
                else:
                    con.execute("UPDATE leads SET calendar_id=?,status='booked' WHERE id=?", (external_id, lead_id))
                self._log(con, lead_id, "effect_confirmed", kind=kind, external_id=external_id)
                return
            if permanent or attempt >= MAX_ATTEMPTS:
                con.execute("UPDATE jobs SET state='dead',error=? WHERE lead_id=? AND kind=?", (error, lead_id, kind))
                con.execute("UPDATE leads SET status='needs_operator' WHERE id=?", (lead_id,))
                self._log(con, lead_id, "failure_alert", kind=kind, error=error, attempt=attempt)
            else:
                delay = 2 ** attempt
                con.execute("UPDATE jobs SET state='pending',due=?,error=? WHERE lead_id=? AND kind=?",
                            (self.clock()+delay, error, lead_id, kind))
                self._log(con, lead_id, "retry_scheduled", kind=kind, error=error, delay_seconds=delay)

    def replay(self, lead_id, kind, actor, reason):
        self._validate_operator(actor, reason)
        with connection(self.path) as con:
            con.execute("BEGIN IMMEDIATE")
            updated = con.execute("""
                UPDATE jobs SET state='pending',attempts=0,error=NULL,due=?
                WHERE lead_id=? AND kind=? AND state='dead'
            """, (self.clock(), lead_id, kind)).rowcount
            if not updated:
                raise ValueError("only a dead job may be replayed")
            con.execute("UPDATE leads SET status='queued' WHERE id=?", (lead_id,))
            self._log(con, lead_id, "operator_replay", kind=kind, actor=actor, reason=reason)

    def drain(self, limit=100):
        completed = 0
        while completed < limit and self.tick():
            completed += 1
        return completed

    def report(self, sla_seconds=300):
        with connection(self.path) as con:
            rows = list(con.execute("SELECT id,status,created,first_touch FROM leads ORDER BY id"))
            logs = list(con.execute("SELECT * FROM audit ORDER BY seq"))
            counts = {r["event"]: r["n"] for r in con.execute("SELECT event,count(*) n FROM audit GROUP BY event")}
            duplicates = con.execute("SELECT count(*) FROM intake").fetchone()[0] - len(rows)
            durations = sorted(r["first_touch"]-r["created"] for r in rows if r["first_touch"] is not None)
            met = sum(d <= sla_seconds for d in durations)
            return {"scope": "synthetic sandbox only", "leads": [{"id": r["id"], "status": r["status"],
                    "first_crm_confirmation_s": round(r["first_touch"]-r["created"], 3) if r["first_touch"] is not None else None}
                    for r in rows], "metrics": {"unique_leads": len(rows),
                    "duplicate_contact_events": duplicates, "booked": sum(r["status"]=="booked" for r in rows),
                    "alerts": counts.get("failure_alert",0), "replays": counts.get("operator_replay",0),
                    "responded_to_crm": len(durations), "crm_sla_seconds": sla_seconds,
                    "crm_sla_met_count": met, "external_effects": self.provider.counts()},
                    "audit": [dict(r) | {"detail": json.loads(r["detail"])} for r in logs]}


def open_workflow(directory, clock=time.time, **kwargs):
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    return Workflow(directory/"workflow.sqlite3", Sandbox(directory/"provider.sqlite3"), clock, **kwargs)
