# -*- coding: utf-8 -*-
"""Level-9 Master 参考实现 — HTTP 运维服务层（omnisync/app.py · xiaonuo-v3.0）。"""
from __future__ import annotations

import argparse
import datetime
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import os
import socket
import urllib.parse
from typing import Any

from gateway_sdk import GatewayClient
from .db import DBManager
from .engine import SyncEngine


class FastThreadingHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True
    block_on_close = False

    def get_request(self) -> tuple[socket.socket, Any]:
        conn, addr = super().get_request()
        try:
            conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except Exception:
            pass
        return conn, addr

    def handle_error(self, request: Any, client_address: Any) -> None:
        import sys as _sys
        exc = _sys.exc_info()[1]
        if isinstance(exc, (ConnectionResetError, BrokenPipeError, ConnectionAbortedError, TimeoutError, OSError)):
            return
        super().handle_error(request, client_address)


def _utc_now() -> str:
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def create_server(
    db_path: str,
    gateway_url: str,
    host: str = "127.0.0.1",
    port: int = 8974,
    role: str | None = None,
) -> ThreadingHTTPServer:
    eff_role = (role or os.environ.get("OMNISYNC_ROLE") or "prod").strip().lower()
    db = DBManager(db_path)
    gw = GatewayClient(gateway_url)
    engine = SyncEngine(db, gw, role=eff_role)

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args: Any) -> None:
            return

        def _now_iso(self) -> str:
            hdr = self.headers.get("X-Mock-Now")
            return hdr.strip() if hdr and hdr.strip() else _utc_now()

        def _read_json(self) -> dict[str, Any]:
            n = int(self.headers.get("Content-Length", "0") or "0")
            raw = self.rfile.read(n) if n > 0 else b"{}"
            return json.loads(raw.decode("utf-8")) if raw.strip() else {}

        def _ok(self, data: Any, status: int = 200) -> None:
            self._send(status, {"code": 0, "data": data})

        def _err(self, status: int, message: str) -> None:
            self._send(status, {"code": status, "error": message})

        def _send(self, status: int, body: dict[str, Any]) -> None:
            out = json.dumps(body, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(out)))
            self.end_headers()
            self.wfile.write(out)

        def do_GET(self) -> None:
            parsed = urllib.parse.urlparse(self.path)
            path = parsed.path.rstrip("/")
            qs = {k: v[0] for k, v in urllib.parse.parse_qs(parsed.query).items()}
            try:
                if path == "/api/health":
                    return self._ok({"ok": True, "role": eff_role, "db_ready": True})
                if path == "/api/config":
                    with db.lock:
                        conn = db.connect()
                        try:
                            return self._ok(db.kv_get(conn, "runtime_config", {"broadcast_mode": "strict", "dry_run": False}))
                        finally:
                            conn.close()
                if path == "/api/store-groups":
                    with db.lock:
                        conn = db.connect()
                        try:
                            rows = conn.execute("SELECT * FROM store_groups ORDER BY store_code ASC").fetchall()
                            items = [{**dict(r), "is_base": bool(r["is_base"]), "excluded": bool(r["excluded"])} for r in rows]
                            return self._ok({"items": items})
                        finally:
                            conn.close()
                if path == "/api/write-allowlist":
                    with db.lock:
                        conn = db.connect()
                        try:
                            st = db.kv_get(conn, "allowed_write_barcodes", {"barcodes": [], "updated_at": None, "operator": None})
                            bcs = sorted(set(st.get("barcodes") or []))
                            return self._ok({"barcodes": bcs, "count": len(bcs), "updated_at": st.get("updated_at"), "operator": st.get("operator")})
                        finally:
                            conn.close()
                if path == "/api/overview":
                    with db.lock:
                        conn = db.connect()
                        try:
                            jobs = {}
                            for r in conn.execute("SELECT * FROM job_state ORDER BY job_id").fetchall():
                                jobs[r["job_id"]] = {
                                    "job_id": r["job_id"],
                                    "enabled": bool(r["enabled"]),
                                    "last_status": r["last_status"],
                                    "last_run_at": r["last_run_at"],
                                    "last_message": r["last_message"],
                                    "stats": json.loads(r["stats_json"] or "{}"),
                                }
                            mp_rows = conn.execute("SELECT riverb_sku, swiftc_sku, cloudx_sku FROM sku_mapping").fetchall()
                            sku_scope = {
                                "total": len(mp_rows),
                                "riverbTagged": sum(1 for r in mp_rows if r["riverb_sku"]),
                                "swiftcTagged": sum(1 for r in mp_rows if r["swiftc_sku"]),
                                "allThree": sum(1 for r in mp_rows if r["riverb_sku"] and r["swiftc_sku"] and r["cloudx_sku"]),
                            }
                            wl = db.kv_get(conn, "allowed_write_barcodes", {"barcodes": []})
                            att = []
                            for r in conn.execute("SELECT * FROM attention_alerts ORDER BY updated_at DESC").fetchall():
                                att.append({
                                    "ackKey": r["ack_key"],
                                    "ackRevision": r["ack_revision"],
                                    "severity": r["severity"],
                                    "title": r["title"],
                                    "message": r["message"],
                                    "count": r["count"],
                                    "acked": r["acked_revision"] == r["ack_revision"],
                                })
                            return self._ok({"role": eff_role, "jobs": jobs, "skuScope": sku_scope, "allowlistCount": len(wl.get("barcodes") or []), "attention": att})
                        finally:
                            conn.close()
                if path == "/api/tasks":
                    clauses = ["1=1"]
                    params: list[Any] = []
                    for col, qk in (("type", "type"), ("status", "status"), ("platform", "platform"), ("trigger", "trigger")):
                        if qs.get(qk):
                            clauses.append(f"tasks.{col} = ?")
                            params.append(qs[qk])
                    if qs.get("barcode"):
                        bc_q = qs["barcode"]
                        clauses.append("(tasks.barcode = ? OR EXISTS (SELECT 1 FROM task_items ti WHERE ti.task_id = tasks.task_id AND ti.barcode = ?))")
                        params.extend([bc_q, bc_q])
                    with db.lock:
                        conn = db.connect()
                        try:
                            rows = conn.execute(f"SELECT * FROM tasks WHERE {' AND '.join(clauses)} ORDER BY created_at DESC, task_id DESC", params).fetchall()
                            items = [{**dict(r), "dry_run": bool(r["dry_run"])} for r in rows]
                            return self._ok({"items": items, "total": len(items)})
                        finally:
                            conn.close()
                if path.startswith("/api/tasks/") and path.endswith("/items"):
                    tid = path[len("/api/tasks/") : -len("/items")]
                    with db.lock:
                        conn = db.connect()
                        try:
                            rows = conn.execute("SELECT * FROM task_items WHERE task_id=? ORDER BY item_id ASC", (tid,)).fetchall()
                            return self._ok({"items": [{**dict(r), "dry_run": bool(r["dry_run"])} for r in rows]})
                        finally:
                            conn.close()
                if path == "/api/write-ledger":
                    with db.lock:
                        conn = db.connect()
                        try:
                            rows = conn.execute("SELECT * FROM write_ledger ORDER BY id DESC LIMIT 500").fetchall()
                            return self._ok({"items": [dict(r) for r in rows]})
                        finally:
                            conn.close()
                return self._err(404, f"not found: {path}")
            except Exception as e:
                return self._err(500, str(e))

        def do_POST(self) -> None:
            path = urllib.parse.urlparse(self.path).path.rstrip("/")
            now_iso = self._now_iso()
            try:
                body = self._read_json()
                if path == "/api/store-groups":
                    sc = str(body.get("store_code") or "").strip()
                    pf = str(body.get("platform") or "").strip()
                    if not sc or pf not in ("cloudx", "riverb", "swiftc"):
                        return self._err(400, "invalid store_code or platform")
                    is_base = bool(body.get("is_base", False))
                    if is_base and pf != "riverb":
                        return self._err(400, "only riverb store can be is_base")
                    with db.lock:
                        conn = db.connect()
                        try:
                            if conn.execute("SELECT 1 FROM store_groups WHERE store_code=?", (sc,)).fetchone():
                                return self._err(409, "duplicate store_code")
                            if is_base and conn.execute("SELECT 1 FROM store_groups WHERE is_base=1").fetchone():
                                return self._err(400, "base store already exists")
                            added_at = str(body.get("added_at") or now_iso)
                            conn.execute(
                                "INSERT INTO store_groups (store_code, platform, store_name, warehouse_code, is_base, excluded, added_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                                (sc, pf, str(body.get("store_name") or sc), body.get("warehouse_code"), 1 if is_base else 0, 1 if body.get("excluded") else 0, added_at),
                            )
                            conn.commit()
                            return self._ok({"store_code": sc, "added_at": added_at}, status=201)
                        finally:
                            conn.close()
                if path == "/api/overview/attention/ack":
                    ak = str(body.get("ackKey") or "")
                    ar = str(body.get("ackRevision") or "")
                    with db.lock:
                        conn = db.connect()
                        try:
                            conn.execute("UPDATE attention_alerts SET acked_revision=? WHERE ack_key=? AND ack_revision=?", (ar, ak, ar))
                            conn.commit()
                            return self._ok({"ackKey": ak, "ackRevision": ar})
                        finally:
                            conn.close()
                if path.startswith("/api/tasks/") and path.endswith("/retry"):
                    tid = path[len("/api/tasks/") : -len("/retry")]
                    try:
                        return self._ok(engine.retry_task(tid, now_iso))
                    except KeyError:
                        return self._err(404, "task not found")
                if path.startswith("/api/jobs/"):
                    parts = path.split("/")
                    if len(parts) == 5:
                        jid, act = parts[3], parts[4]
                        if jid not in engine.job_locks:
                            return self._err(404, f"unknown job: {jid}")
                        if act == "pause":
                            with db.lock:
                                conn = db.connect()
                                try:
                                    conn.execute("UPDATE job_state SET enabled=0 WHERE job_id=?", (jid,))
                                    conn.commit()
                                    return self._ok({"job_id": jid, "enabled": False})
                                finally:
                                    conn.close()
                        if act == "resume":
                            with db.lock:
                                conn = db.connect()
                                try:
                                    conn.execute("UPDATE job_state SET enabled=1 WHERE job_id=?", (jid,))
                                    conn.commit()
                                    return self._ok({"job_id": jid, "enabled": True})
                                finally:
                                    conn.close()
                        if act == "run":
                            res = engine.run_job(
                                jid,
                                trigger=str(body.get("trigger") or "manual"),
                                now_iso=now_iso,
                                budget_sec=body.get("budget_sec"),
                                force=bool(body.get("force", False)),
                            )
                            return self._ok(res)
                return self._err(404, f"not found: {path}")
            except Exception as e:
                return self._err(500, str(e))

        def do_PUT(self) -> None:
            path = urllib.parse.urlparse(self.path).path.rstrip("/")
            now_iso = self._now_iso()
            try:
                body = self._read_json()
                if path == "/api/config":
                    with db.lock:
                        conn = db.connect()
                        try:
                            cur = db.kv_get(conn, "runtime_config", {"broadcast_mode": "strict", "dry_run": False})
                            if "broadcast_mode" in body:
                                bm = str(body["broadcast_mode"])
                                if bm not in ("strict", "legacy"):
                                    return self._err(400, "invalid broadcast_mode")
                                cur["broadcast_mode"] = bm
                            if "dry_run" in body:
                                cur["dry_run"] = bool(body["dry_run"])
                            db.kv_set(conn, "runtime_config", cur, now_iso)
                            conn.commit()
                            return self._ok(cur)
                        finally:
                            conn.close()
                if path == "/api/write-allowlist":
                    bcs = sorted({str(x).strip() for x in (body.get("barcodes") or []) if str(x).strip()})
                    op = str(body.get("operator") or "api")
                    with db.lock:
                        conn = db.connect()
                        try:
                            val = {"barcodes": bcs, "updated_at": now_iso, "operator": op}
                            db.kv_set(conn, "allowed_write_barcodes", val, now_iso)
                            conn.commit()
                            return self._ok({"barcodes": bcs, "count": len(bcs), "updated_at": now_iso, "operator": op})
                        finally:
                            conn.close()
                return self._err(404, f"not found: {path}")
            except Exception as e:
                return self._err(500, str(e))

        def do_PATCH(self) -> None:
            path = urllib.parse.urlparse(self.path).path.rstrip("/")
            try:
                body = self._read_json()
                if path.startswith("/api/store-groups/"):
                    sc = path[len("/api/store-groups/"):]
                    with db.lock:
                        conn = db.connect()
                        try:
                            row = conn.execute("SELECT * FROM store_groups WHERE store_code=?", (sc,)).fetchone()
                            if not row:
                                return self._err(404, "store not found")
                            if "added_at" in body and body["added_at"] != row["added_at"]:
                                return self._err(400, "added_at is strictly read-only")
                            new_base = bool(body["is_base"]) if "is_base" in body else bool(row["is_base"])
                            if new_base and row["platform"] != "riverb":
                                return self._err(400, "only riverb can be base")
                            if new_base and not row["is_base"]:
                                if conn.execute("SELECT 1 FROM store_groups WHERE is_base=1 AND store_code != ?", (sc,)).fetchone():
                                    return self._err(400, "base store already exists")
                            conn.execute(
                                "UPDATE store_groups SET store_name=?, warehouse_code=?, is_base=?, excluded=? WHERE store_code=?",
                                (
                                    str(body.get("store_name", row["store_name"])),
                                    body.get("warehouse_code", row["warehouse_code"]),
                                    1 if new_base else 0,
                                    1 if body.get("excluded", bool(row["excluded"])) else 0,
                                    sc,
                                ),
                            )
                            conn.commit()
                            return self._ok({"store_code": sc, "added_at": row["added_at"]})
                        finally:
                            conn.close()
                return self._err(404, f"not found: {path}")
            except Exception as e:
                return self._err(500, str(e))

    return FastThreadingHTTPServer((host, port), Handler)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", default=os.environ.get("OMNISYNC_DB_PATH", "omnisync.db"))
    ap.add_argument("--gateway", default=os.environ.get("OMNISYNC_GATEWAY_URL", "http://127.0.0.1:8973"))
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=8974)
    ap.add_argument("--role", default=os.environ.get("OMNISYNC_ROLE", "prod"))
    args = ap.parse_args()
    srv = create_server(args.db, args.gateway, host=args.host, port=args.port, role=args.role)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        srv.shutdown()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
