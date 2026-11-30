"""Flask control panel for the scanning-batch UDP tunnel drill.

Run locally:      python3 app.py
Open:             http://127.0.0.1:8000
With Docker:      docker compose up --build

All state lives in one :class:`sim.Simulation`; this module is only the HTTP
surface around it.
"""

from __future__ import annotations

import logging
import os

from flask import Flask, jsonify, render_template, request

from sim import (
    DEFAULT_BATCH_SIZE,
    MAX_BATCH_SIZE,
    MAX_LIMIT,
    MIN_LIMIT,
    Simulation,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)

app = Flask(__name__)
app.config["JSON_AS_ASCII"] = False

sim = Simulation()


def _error(message: str, status: int = 400):
    return jsonify({"ok": False, "error": message}), status


def _int_field(name: str, default=None):
    raw = request.get_json(silent=True) or request.form
    value = raw.get(name, default)
    if value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        raise ValueError(f"字段 {name} 必须是整数") from None


@app.get("/")
def index():
    return render_template("index.html")


@app.get("/api/state")
def state():
    return jsonify({"ok": True, "state": sim.snapshot()})


@app.get("/api/config")
def config():
    return jsonify(
        {
            "ok": True,
            "config": {
                "min_limit": MIN_LIMIT,
                "max_limit": MAX_LIMIT,
                "default_batch": DEFAULT_BATCH_SIZE,
                "max_batch": MAX_BATCH_SIZE,
            },
        }
    )


@app.post("/api/batch")
def start_batch():
    try:
        size = _int_field("size", DEFAULT_BATCH_SIZE)
    except ValueError as exc:
        return _error(str(exc))
    batch_id = sim.start_batch(size)
    return jsonify({"ok": True, "batch_id": batch_id})


@app.post("/api/tunnel/limit")
def set_limit():
    raw = request.get_json(silent=True) or request.form
    tunnel = raw.get("tunnel")
    try:
        limit = _int_field("limit")
        if limit is None:
            return _error("缺少 limit")
        if tunnel not in sim.tunnels:
            return _error("未知隧道")
        sim.set_limit(tunnel, limit)
    except ValueError as exc:
        return _error(str(exc))
    return jsonify({"ok": True})


@app.post("/api/tunnel/active")
def switch_tunnel():
    raw = request.get_json(silent=True) or request.form
    tunnel = raw.get("tunnel")
    if tunnel not in sim.tunnels:
        return _error("未知隧道")
    sim.switch_tunnel(tunnel)
    return jsonify({"ok": True})


@app.post("/api/hold")
def arm_hold():
    raw = request.get_json(silent=True) or request.form
    tunnel = raw.get("tunnel")
    kind = raw.get("kind")
    try:
        sim.arm_hold(tunnel, kind)
    except ValueError as exc:
        return _error(str(exc))
    return jsonify({"ok": True})


@app.post("/api/hold/cancel")
def cancel_hold():
    raw = request.get_json(silent=True) or request.form
    tunnel = raw.get("tunnel")
    kind = raw.get("kind")
    try:
        sim.cancel_hold(tunnel, kind)
    except ValueError as exc:
        return _error(str(exc))
    return jsonify({"ok": True})


@app.post("/api/release")
def release():
    try:
        held_id = _int_field("id")
    except ValueError as exc:
        return _error(str(exc))
    sim.release_holds(held_id)
    return jsonify({"ok": True})


@app.post("/api/reset")
def reset():
    sim.reset()
    return jsonify({"ok": True})


@app.errorhandler(404)
def not_found(_exc):
    return _error("not found", 404)


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "8000"))
    app.run(host="0.0.0.0", port=port, threaded=True, debug=False)
