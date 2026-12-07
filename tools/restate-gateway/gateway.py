"""restate-gateway: the durable-server HTTP subset the hosted path uses, backed by a self-hosted Restate.

A yardstick (plan T27), not a product. One process holds two things:

- the Restate deployment: a Virtual Object ``Entity`` (key ``type/id``) keeps each entity in Restate's K/V
  (``meta``: inbox, version, Updates, timers...; ``snap``: the state; ``ev/<seq>``: the events). Its
  exclusive handler ``apply`` runs the engine's hosted decisions (a port of crates/engine/src/engine.rs);
  sends to other entities go through ``object_send``, timers are delayed self-sends with a generation.
- the HTTP front the durable-reducer client speaks (crates/server/src/lib.rs). It calls Restate's ingress.
  Leases, long-poll wakeups, the ready set, ephemeral events, worker liveness and build routing stay in its
  memory as hints, as the durable server keeps leases in memory: the truth is in Restate.

Gaps (known): no effects, no dev clock (Restate timers run on the real clock), builds and worker liveness are
not durable, no event retention trim beyond ``/v1/events/trim``.
"""

from __future__ import annotations

import argparse
import asyncio
import collections
import copy
import hashlib
import json
import time
import urllib.parse
from datetime import timedelta
from typing import Any

import httpx
import restate
from hypercorn.asyncio import serve
from hypercorn.config import Config as HypercornConfig
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route

EPH_BITS = 20
EPH_MASK = (1 << EPH_BITS) - 1
PROMISE = "__promise__"
MAX_BATCH = 64
MAX_WAIT_MS = 30_000
RECHECK_S = 0.1
EVENT_CACHE = 4096
EPHEMERAL_CAP = 10_000
UPDATE_RETENTION = 100_000
DEDUP_CAP = 100_000
RETENTION_MS = 24 * 3_600_000
MAX_FAILURES = 10
RETRY_BASE_MS = 1_000


class Refused(Exception):
    STATUS = {
        "not_found": 404,
        "stale_lease": 409,
        "version_conflict": 409,
        "blocked": 409,
        "ended": 409,
        "invalid": 400,
        "too_large": 413,
    }

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message

    def body(self) -> dict[str, Any]:
        return {"code": self.code, "message": self.message}


def now_ms() -> int:
    return int(time.time() * 1000)


def key_of(entity: dict[str, str]) -> str:
    return f"{entity['type']}/{entity['id']}"


def entity_of(key: str) -> dict[str, str]:
    ty, _, id_ = key.partition("/")
    return {"type": ty, "id": id_}


# ---------------------------------------------------------------------------
# The engine's hosted decisions, on one entity's ``meta`` (a port of engine.rs)
# ---------------------------------------------------------------------------


def new_meta() -> dict[str, Any]:
    return {
        "version": 0,
        "next_seq": 1,
        "inbox": [],
        "updates": {},
        "done_updates": [],
        "dedup": {},
        "dedup_order": [],
        "ended": None,
        "paused": None,
        "failures": 0,
        "retry_wait": False,
        "retry_gen": 0,
        "active": False,
        "pinned_build": None,
        "promises": {},
        "next_event_seq": 1,
        "events_first": 1,
        "last_commit_token": None,
        "timers": {},
        "timer_gen": 0,
    }


def refuse_ended(key: str, meta: dict[str, Any] | None) -> None:
    if meta is not None and meta["ended"] is not None:
        raise Refused("ended", f"{key} is {meta['ended']['status']}")


def validate_action(action: Any) -> None:
    if not isinstance(action, dict) or not action.get("type"):
        raise Refused("invalid", "an action needs a type")


def push_item(meta: dict[str, Any], action: dict[str, Any], source: dict[str, Any], update_id: str | None = None) -> int:
    seq = meta["next_seq"]
    meta["next_seq"] += 1
    item: dict[str, Any] = {"seq": seq, "action": action, "source": source}
    if update_id is not None:
        item["update_id"] = update_id
    meta["inbox"].append(item)
    return seq


def update_reply(u: dict[str, Any]) -> dict[str, Any]:
    status = u["status"]
    if status["state"] == "pending":
        return {"state": "pending", "seq": u["seq"]}
    return {"state": "done", "outcome": status["outcome"], "version": status["version"]}


def finish_update(meta: dict[str, Any], update_id: str, outcome: dict[str, Any], version: int, at: int) -> None:
    u = meta["updates"].get(update_id)
    if u is None:
        return
    u["status"] = {"state": "done", "outcome": outcome, "version": version}
    u["done_at"] = at
    meta["done_updates"].append(update_id)
    while len(meta["done_updates"]) > UPDATE_RETENTION:
        meta["updates"].pop(meta["done_updates"].pop(0), None)


def end(meta: dict[str, Any], status: str, output: Any, at: int) -> None:
    meta["active"] = False
    error = f"entity ended: {status}"
    meta["ended"] = {"status": status, "output": output, "at": at, "version": meta["version"]}
    for item in meta["inbox"]:
        uid = item.get("update_id")
        if uid and meta["updates"].get(uid, {}).get("status", {}).get("state") == "pending":
            finish_update(meta, uid, {"status": "err", "error": error}, meta["version"], at)


def apply_patch(state: Any, ops: list[dict[str, Any]]) -> Any:
    """``durable_patch::apply`` (the dashboard's patch.ts format): add, remove, replace, append, test,
    copy, move; raises ValueError where Rust errs."""

    def tokens(path: str) -> list[str]:
        if not path.startswith("/"):
            raise ValueError(f"path {path!r} does not start with /")
        return [t.replace("~1", "/").replace("~0", "~") for t in path[1:].split("/")]

    def index(token: str) -> int:
        if not token.isascii() or not token.isdigit():
            raise ValueError(f"no array index {token!r}")
        return int(token)

    def own(at: Any, token: str) -> Any:
        if isinstance(at, dict):
            return at[token] if token in at else KeyError
        if isinstance(at, list) and token.isdigit() and (token == "0" or not token.startswith("0")):
            return at[int(token)] if int(token) < len(at) else KeyError
        return KeyError

    def find(at: Any, path: str) -> Any:
        if path == "":
            return at
        for token in tokens(path):
            at = own(at, token)
            if at is KeyError:
                return KeyError
        return at

    def parent(at: Any, path: str) -> tuple[Any, str]:
        *steps, last = tokens(path)
        for token in steps:
            at = own(at, token)
            if at is KeyError:
                raise ValueError(f"{path} does not resolve")
        if not isinstance(at, dict | list):
            raise ValueError(f"{path} does not resolve")
        return at, last

    def put(at: Any, path: str, value: Any, insert: bool, strict: bool = False) -> None:
        holder, key = parent(at, path)
        if isinstance(holder, dict):
            holder[key] = value
        elif insert and key == "-":
            holder.append(value)
        elif insert:
            if strict and index(key) > len(holder):
                raise ValueError(f"{path} is past the end")
            holder.insert(index(key), value)
        elif index(key) < len(holder):
            holder[index(key)] = value
        elif index(key) == len(holder):
            holder.append(value)
        else:
            raise ValueError(f"{path} is past the end")

    def take(at: Any, path: str) -> Any:
        holder, key = parent(at, path)
        if isinstance(holder, dict):
            return holder.pop(key, KeyError)
        i = index(key)
        return holder.pop(i) if i < len(holder) else KeyError

    for op in ops:
        kind, path = op["op"], op["path"]
        if kind == "append":
            # As patch.ts: "" and "/" are the root; no string there skips the op.
            if path in ("", "/"):
                if isinstance(state, str):
                    state += op["value"]
                continue
            if not path.startswith("/"):
                continue
            *steps, last = tokens(path)
            holder = find(state, "/" + "/".join(t.replace("~", "~0").replace("/", "~1") for t in steps)) if steps else state
            if holder is not KeyError and isinstance(own(holder, last), str):
                if isinstance(holder, dict):
                    holder[last] += op["value"]
                else:
                    holder[int(last)] += op["value"]
        elif (kind == "replace" and path in ("", "/")) or (kind == "add" and path == ""):
            state = copy.deepcopy(op["value"])
        elif kind in ("add", "replace"):
            put(state, path, copy.deepcopy(op["value"]), insert=kind == "add")
        elif kind == "remove":
            take(state, path)
        elif kind == "test":
            found = find(state, path)
            if found is KeyError or found != op["value"]:
                raise ValueError(f"test {path} failed")
        elif kind in ("copy", "move"):
            found = find(state, op["from"])
            if found is KeyError:
                raise ValueError(f"from {op['from']} does not resolve")
            if kind == "move":
                if op["from"] == "":
                    continue
                found = take(state, op["from"])
            value = copy.deepcopy(found)
            if path == "":
                state = value
            else:
                put(state, path, value, insert=True, strict=True)
        else:
            raise ValueError(f"unknown op {kind}")
    return state


class Txn:
    """What one ``apply`` writes: the new meta, maybe a new state, new events, sends and timers to arm."""

    def __init__(self, key: str, meta: dict[str, Any] | None) -> None:
        self.key = key
        self.meta = meta
        self.snap: dict[str, Any] | None = None
        self.events: list[dict[str, Any]] = []
        self.sends: list[tuple[str, dict[str, Any]]] = []
        self.timers: list[tuple[str, int, int]] = []
        self.retry: tuple[int, int] | None = None
        self.trim: tuple[int, int] | None = None
        self.deleted = False

    def created(self) -> dict[str, Any]:
        if self.meta is None:
            self.meta = new_meta()
        return self.meta

    def known(self) -> dict[str, Any]:
        if self.meta is None:
            raise Refused("not_found", self.key)
        return self.meta


def decide_send(t: Txn, now: int, op: dict[str, Any]) -> dict[str, Any]:
    validate_action(op["action"])
    refuse_ended(t.key, t.meta)
    dedup_key = op.get("idempotency_key")
    if dedup_key and t.meta is not None:
        d = t.meta["dedup"].get(dedup_key)
        if d is not None and d["at"] + RETENTION_MS > now:
            return {"seq": d["seq"], "duplicate": True}
    meta = t.created()
    seq = push_item(meta, op["action"], {"kind": "client"})
    if dedup_key:
        if dedup_key in meta["dedup"]:
            meta["dedup_order"].remove(dedup_key)
        meta["dedup"][dedup_key] = {"seq": seq, "at": now}
        meta["dedup_order"].append(dedup_key)
        while len(meta["dedup_order"]) > DEDUP_CAP:
            meta["dedup"].pop(meta["dedup_order"].pop(0), None)
    return {"seq": seq, "duplicate": False}


def decide_update(t: Txn, now: int, op: dict[str, Any]) -> dict[str, Any]:
    validate_action(op["action"])
    update_id = op["update_id"]
    if not update_id:
        raise Refused("invalid", "empty update id")
    if t.meta is not None:
        u = t.meta["updates"].get(update_id)
        if u is not None and (u["status"]["state"] == "pending" or u.get("done_at", 0) + RETENTION_MS > now):
            return update_reply(u)
    refuse_ended(t.key, t.meta)
    meta = t.created()
    if meta["updates"].pop(update_id, None) is not None and update_id in meta["done_updates"]:
        meta["done_updates"].remove(update_id)
    seq = push_item(meta, op["action"], {"kind": "client"}, update_id)
    meta["updates"][update_id] = {"seq": seq, "status": {"state": "pending"}, "done_at": 0}
    return {"state": "pending", "seq": seq}


def decide_resolve(t: Txn, now: int, op: dict[str, Any]) -> dict[str, Any]:
    name = op["promise"]
    promise = (t.meta or {}).get("promises", {}).get(name)
    if promise is None:
        raise Refused("not_found", f"promise {name} of {t.key}")
    if promise["resolved"] is not None:
        return {"seq": promise["resolved"]["seq"], "duplicate": True}
    refuse_ended(t.key, t.meta)
    action = {"type": PROMISE, "payload": {"promise": name, "value": op.get("value")}}
    seq = push_item(t.meta, action, {"kind": "client"})
    promise["resolved"] = {"at": now, "seq": seq}
    return {"seq": seq, "duplicate": False}


async def decide_commit(t: Txn, now: int, op: dict[str, Any], ctx: restate.ObjectContext) -> dict[str, Any]:
    req, lease = op["req"], op.get("lease")
    meta = t.known()
    token, base = req["token"], req["base_version"]
    if meta["last_commit_token"] == token and meta["version"] == base + 1:
        return {"version": meta["version"], "duplicate": True, "effects": []}
    refuse_ended(t.key, meta)
    if lease is None:
        raise Refused("stale_lease", "stale lease: the entity was leased to someone else or the server restarted")
    if not req.get("hosted"):
        raise Refused("invalid", "the restate gateway takes hosted commits only")
    if base != meta["version"]:
        raise Refused("version_conflict", f"version conflict: entity is at {meta['version']}, commit was based on {base}")
    through, leased_through = req["through_seq"], lease["through_seq"]
    consumed = (meta["inbox"][0]["seq"] if meta["inbox"] else meta["next_seq"]) - 1
    if through < consumed or through > leased_through:
        raise Refused("invalid", f"through_seq {through} is outside the delivered items ({consumed}..={leased_through})")
    outcome = req["outcome"]
    answered: set[str] = set()
    for r in outcome.get("update_results", []):
        u = meta["updates"].get(r["update_id"])
        pending = u is not None and u["seq"] <= leased_through and u["status"]["state"] == "pending"
        if not pending or r["update_id"] in answered:
            raise Refused("invalid", f"update {r['update_id']} is not a delivered pending update, or is answered twice")
        answered.add(r["update_id"])
    delivered = {i["seq"] for i in meta["inbox"] if i["seq"] <= leased_through}
    for r in outcome.get("rejected", []):
        if r["seq"] not in delivered:
            raise Refused("invalid", f"rejected seq {r['seq']} was not delivered")
    if outcome.get("effects"):
        raise Refused("invalid", "the restate gateway runs no effects")
    for s in outcome.get("sends", []):
        validate_action(s["action"])
    for tm in outcome.get("timers", []):
        validate_action(tm["action"])
    if (outcome.get("end") or {}).get("status") == "terminated":
        raise Refused("invalid", "an entity cannot terminate itself: end it")
    if req.get("state") is not None and req.get("state_patch") is not None:
        raise Refused("invalid", "a commit carries a state or a state patch, not both")
    version = meta["version"] + 1
    if req.get("state") is not None:
        t.snap = {"version": version, "schema": req["state"]["schema"], "state": req["state"]["state"]}
    elif req.get("state_patch") is not None:
        patch = req["state_patch"]
        snap = await ctx.get("snap")
        if snap is None:
            raise Refused("invalid", "a state patch needs a stored state to apply to")
        try:
            snap["state"] = apply_patch(snap["state"], patch["ops"])
        except (ValueError, KeyError, TypeError) as why:
            raise Refused("invalid", f"state patch does not apply: {why}") from None
        snap["version"], snap["schema"] = version, patch["schema"]
        t.snap = snap
    # Decided: apply (apply_hosted_commit + apply_outputs).
    meta["inbox"] = [i for i in meta["inbox"] if i["seq"] > through]
    meta["version"] = version
    meta["last_commit_token"] = token
    meta["failures"] = 0
    for data in outcome.get("events", []):
        t.events.append({"seq": meta["next_event_seq"], "at": now, "data": data})
        meta["next_event_seq"] += 1
    if outcome.get("active") is not None:
        meta["active"] = outcome["active"]
    pin = outcome.get("pin") if outcome.get("pin") is not None else outcome.get("active")
    if pin is True:
        meta["pinned_build"] = lease.get("build")
    elif pin is False:
        meta["pinned_build"] = None
    for name in outcome.get("promises", []):
        meta["promises"].setdefault(name, {"opened_at": now, "resolved": None})
    for k in outcome.get("cancel_timers", []):
        meta["timers"].pop(k, None)
    for tm in outcome.get("timers", []):
        meta["timer_gen"] += 1
        meta["timers"][tm["key"]] = {"gen": meta["timer_gen"], "fire_at": now + tm["after_ms"], "action": tm["action"]}
        t.timers.append((tm["key"], meta["timer_gen"], tm["after_ms"]))
    for s in outcome.get("sends", []):
        t.sends.append((key_of(s["to"]), {"action": s["action"], "from": entity_of(t.key)}))
    for r in outcome.get("update_results", []):
        result = {k: v for k, v in r.items() if k != "update_id"}
        finish_update(meta, r["update_id"], result, version, now)
    if outcome.get("end") is not None:
        end(meta, outcome["end"]["status"], outcome["end"].get("output"), now)
    return {"version": version, "duplicate": False, "effects": []}


def decide_terminate(t: Txn, now: int, op: dict[str, Any]) -> dict[str, Any]:
    meta = t.known()
    refuse_ended(t.key, meta)
    end(meta, "terminated", {"reason": op.get("reason", "")}, now)
    return {"ok": True}


def decide_delete(t: Txn, now: int, op: dict[str, Any]) -> dict[str, Any]:
    meta = t.known()
    if meta["ended"] is None:
        end(meta, "terminated", {"reason": op.get("reason", "")}, now)
    t.deleted = True
    return {"ok": True}


def decide_pause(t: Txn, now: int, op: dict[str, Any]) -> dict[str, Any]:
    meta = t.known()
    if meta["paused"] is None and meta["ended"] is None:
        meta["paused"] = {"at": now, "failures": meta["failures"], "error": op.get("reason", "")}
    return {"ok": True}


def decide_resume(t: Txn, now: int, op: dict[str, Any]) -> dict[str, Any]:
    meta = t.known()
    if meta["paused"] is not None:
        meta["paused"], meta["failures"], meta["retry_wait"] = None, 0, False
    return {"ok": True}


def decide_fail(t: Txn, now: int, op: dict[str, Any]) -> dict[str, Any]:
    meta = t.known()
    if not op.get("leased"):
        raise Refused("stale_lease", "stale lease: the entity was leased to someone else or the server restarted")
    meta["failures"] += 1
    failures = meta["failures"]
    if failures < MAX_FAILURES:
        backoff = min(RETRY_BASE_MS * (1 << min(failures - 1, 16)), 60_000)
        meta["retry_wait"] = True
        meta["retry_gen"] += 1
        t.retry = (meta["retry_gen"], backoff)
    else:
        meta["paused"] = {"at": now, "failures": failures, "error": op.get("error", "")}
    return {"ok": True}


def decide_trim(t: Txn, now: int, op: dict[str, Any]) -> dict[str, Any]:
    meta = t.known()
    upto = op["upto"] >> EPH_BITS
    first = meta["events_first"]
    upto = min(upto, meta["next_event_seq"] - 1)
    if upto >= first:
        t.trim = (first, upto)
        meta["events_first"] = upto + 1
    return {"ok": True}


DECISIONS = {
    "send": decide_send,
    "update": decide_update,
    "resolve": decide_resolve,
    "terminate": decide_terminate,
    "delete": decide_delete,
    "pause": decide_pause,
    "resume": decide_resume,
    "fail": decide_fail,
    "trim": decide_trim,
}


# ---------------------------------------------------------------------------
# The Restate Virtual Object
# ---------------------------------------------------------------------------

entity = restate.VirtualObject("Entity", enable_lazy_state=True)
GATEWAY: Gateway | None = None


def finish(ctx: restate.ObjectContext, t: Txn) -> None:
    """Write a decided transaction to Restate and tell the front (a hint: the truth is in Restate)."""

    if t.deleted:
        ctx.clear_all()
        if GATEWAY is not None:
            GATEWAY.observe(t.key, None, [])
        return
    assert t.meta is not None
    ctx.set("meta", t.meta)
    if t.snap is not None:
        ctx.set("snap", t.snap)
    for ev in t.events:
        ctx.set(f"ev/{ev['seq']}", {"at": ev["at"], "data": ev["data"]})
    if t.trim is not None:
        for seq in range(t.trim[0], t.trim[1] + 1):
            ctx.clear(f"ev/{seq}")
    for to, arg in t.sends:
        ctx.object_send(deliver, to, arg)
    for k, gen, after_ms in t.timers:
        ctx.object_send(timer_fired, t.key, {"key": k, "gen": gen}, send_delay=timedelta(milliseconds=after_ms))
    if t.retry is not None:
        gen, after_ms = t.retry
        ctx.object_send(retry_fired, t.key, {"gen": gen}, send_delay=timedelta(milliseconds=after_ms))
    if GATEWAY is not None:
        GATEWAY.observe(t.key, t.meta, t.events)


@entity.handler()
async def apply(ctx: restate.ObjectContext, op: dict[str, Any]) -> dict[str, Any]:
    t = Txn(ctx.key(), await ctx.get("meta"))
    try:
        if op["kind"] == "commit":
            reply = await decide_commit(t, op["now"], op, ctx)
        else:
            reply = DECISIONS[op["kind"]](t, op["now"], op)
    except Refused as r:
        return {"err": r.body()}
    finish(ctx, t)
    return {"ok": reply}


@entity.handler()
async def deliver(ctx: restate.ObjectContext, arg: dict[str, Any]) -> None:
    """A send of another entity's commit (``push_item`` with an entity source)."""

    t = Txn(ctx.key(), await ctx.get("meta"))
    push_item(t.created(), arg["action"], {"kind": "entity", "from": arg["from"]})
    finish(ctx, t)


@entity.handler()
async def timer_fired(ctx: restate.ObjectContext, arg: dict[str, Any]) -> None:
    t = Txn(ctx.key(), await ctx.get("meta"))
    timer = (t.meta or {}).get("timers", {}).get(arg["key"])
    if timer is None or timer["gen"] != arg["gen"]:
        return  # cancelled, or armed again since
    del t.meta["timers"][arg["key"]]
    push_item(t.meta, timer["action"], {"kind": "timer", "key": arg["key"]})
    finish(ctx, t)


@entity.handler()
async def retry_fired(ctx: restate.ObjectContext, arg: dict[str, Any]) -> None:
    t = Txn(ctx.key(), await ctx.get("meta"))
    if t.meta is None or t.meta["retry_gen"] != arg["gen"] or not t.meta["retry_wait"]:
        return
    t.meta["retry_wait"] = False
    finish(ctx, t)


@entity.handler(kind="shared")
async def get(ctx: restate.ObjectSharedContext, arg: dict[str, Any]) -> dict[str, Any]:
    meta = await ctx.get("meta")
    snap = await ctx.get("snap") if arg.get("snap") and meta is not None else None
    return {"meta": meta, "snap": snap}


@entity.handler(kind="shared")
async def events(ctx: restate.ObjectSharedContext, arg: dict[str, Any]) -> list[dict[str, Any]]:
    out = []
    for seq in range(arg["from"], arg["to"]):
        ev = await ctx.get(f"ev/{seq}")
        if ev is not None:
            out.append({"seq": seq, **ev})
    return out


# ---------------------------------------------------------------------------
# The HTTP front
# ---------------------------------------------------------------------------


def refused(code: str, message: str) -> JSONResponse:
    return JSONResponse({"error": {"code": code, "message": message}}, status_code=Refused.STATUS.get(code, 400))


def shard_of(key: str, n: int) -> int:
    return int.from_bytes(hashlib.sha256(key.encode()).digest()[:8], "big") % n


class Gateway:
    def __init__(self, ingress: str, admin: str, lease_ttl_ms: int) -> None:
        self.ingress, self.admin, self.lease_ttl_ms = ingress.rstrip("/"), admin.rstrip("/"), lease_ttl_ms
        self.http = httpx.AsyncClient(timeout=120, limits=httpx.Limits(max_connections=512))
        self.metas: dict[str, dict[str, Any] | None] = {}
        self.events: dict[str, collections.deque[dict[str, Any]]] = {}
        self.leases: dict[str, dict[str, Any]] = {}
        self.ready: dict[str, None] = {}
        self.ephemeral: dict[str, collections.deque[dict[str, Any]]] = {}
        self.changed = asyncio.Event()
        self.epoch = int(time.time()) & 0xFFFF_FFFF
        self.counter = 0
        self.gone: dict[str, float] = {}
        self.seen: dict[str, int] = {}
        self.seen_since: int | None = None
        self.builds: dict[str, Any] = {"current": None, "ramp": None, "known": set()}

    # -- hints ---------------------------------------------------------------

    def observe(self, key: str, meta: dict[str, Any] | None, new_events: list[dict[str, Any]]) -> None:
        self.metas[key] = meta
        if meta is None:
            self.leases.pop(key, None)
            self.events.pop(key, None)
            self.ephemeral.pop(key, None)
            self.ready.pop(key, None)
        else:
            if new_events:
                cache = self.events.setdefault(key, collections.deque(maxlen=EVENT_CACHE))
                cache.extend(new_events)
                floor = (meta["next_event_seq"] - 1) << EPH_BITS
                ring = self.ephemeral.get(key)
                if ring:
                    self.ephemeral[key] = collections.deque((e for e in ring if e["cursor"] > floor), maxlen=EPHEMERAL_CAP)
            if meta["ended"] is not None or meta["paused"] is not None:
                self.leases.pop(key, None)
                if meta["ended"] is not None:
                    self.ephemeral.pop(key, None)
            self.mark_ready(key)
        self.notify()

    def notify(self) -> None:
        self.changed.set()
        self.changed = asyncio.Event()

    async def wait_change(self, deadline: float) -> bool:
        left = deadline - time.monotonic()
        if left <= 0:
            return False
        try:
            await asyncio.wait_for(self.changed.wait(), min(left, RECHECK_S))
        except TimeoutError:
            pass
        return True

    def eligible(self, key: str) -> bool:
        m = self.metas.get(key)
        return (
            m is not None
            and bool(m["inbox"] or m["active"])
            and m["ended"] is None
            and m["paused"] is None
            and not m["retry_wait"]
            and key not in self.leases
        )

    def mark_ready(self, key: str) -> None:
        if self.eligible(key):
            self.ready[key] = None

    def expire_leases(self, now: int) -> None:
        for key in [k for k, lease in self.leases.items() if lease["expires_at"] <= now]:
            del self.leases[key]
            self.mark_ready(key)

    # -- Restate calls -------------------------------------------------------

    async def call(self, key: str, handler: str, arg: Any) -> Any:
        url = f"{self.ingress}/Entity/{urllib.parse.quote(key, safe='')}/{handler}"
        r = await self.http.post(url, json=arg)
        if r.status_code >= 300:
            raise RuntimeError(f"restate {handler} {key}: {r.status_code} {r.text}")
        return r.json()

    async def apply(self, key: str, op: dict[str, Any]) -> Any:
        op = {**op, "now": now_ms()}
        answer = await self.call(key, "apply", op)
        if "err" in answer:
            raise Refused(answer["err"]["code"], answer["err"]["message"])
        return answer["ok"]

    async def ensure(self, key: str) -> dict[str, Any] | None:
        if key not in self.metas:
            got = await self.call(key, "get", {})
            if key not in self.metas:
                self.metas[key] = got["meta"]
                if got["meta"] is not None:
                    self.mark_ready(key)
        return self.metas[key]

    async def load(self) -> int:
        """At start: every entity Restate holds, so the ready set knows the ones a lost owner left active."""

        deadline = time.monotonic() + 60
        while True:
            # Right after a start, the partitions may not have a leader yet: the query fails until they do.
            r = await self.http.post(
                f"{self.admin}/query",
                json={"query": "SELECT service_key FROM state WHERE service_name = 'Entity' AND key = 'meta'"},
                headers={"accept": "application/json"},
            )
            if r.status_code < 300 or time.monotonic() > deadline:
                break
            await asyncio.sleep(0.2)
        r.raise_for_status()
        keys = [row["service_key"] for row in r.json().get("rows", [])]
        for key in keys:
            await self.ensure(key)
        return len(keys)

    # -- builds and workers ---------------------------------------------------

    def target_build(self, key: str) -> str | None:
        current, ramp = self.builds["current"], self.builds["ramp"]
        if current is None:
            return None
        if ramp is not None and shard_of(key, 100) < ramp["percent"]:
            return ramp["build"]
        return current

    def wanted_build(self, key: str) -> str | None:
        m = self.metas.get(key)
        if m is not None and m["pinned_build"] is not None:
            return m["pinned_build"]
        return self.target_build(key)

    def note_seen(self, deployment: str | None) -> None:
        if deployment:
            now = now_ms()
            if self.seen_since is None:
                self.seen_since = now
            self.seen[deployment] = now

    # -- endpoints -----------------------------------------------------------

    async def poll(self, b: dict[str, Any]) -> Any:
        self.note_seen(b.get("deployment"))
        worker, types, build = b["worker"], b.get("types") or [], b.get("build")
        if build and build not in self.builds["known"]:
            self.builds["known"].add(build)
            self.builds["current"] = build
            for k in list(self.metas):
                self.mark_ready(k)
        started = time.monotonic()
        self.gone.pop(worker, None)
        deadline = started + min(b.get("wait_ms", 0), MAX_WAIT_MS) / 1000
        while True:
            if self.gone.get(worker, 0) >= started and worker in self.gone:
                return None
            now = now_ms()
            self.expire_leases(now)
            for key in list(self.ready):
                if not self.eligible(key):
                    del self.ready[key]
                    continue
                wanted = self.wanted_build(key)
                if wanted is not None and wanted != build:
                    continue
                if types and key.partition("/")[0] not in types:
                    continue
                del self.ready[key]
                return self.grant(now, worker, key, build)
            if not await self.wait_change(deadline):
                return None

    def grant(self, now: int, worker: str, key: str, build: str | None) -> dict[str, Any]:
        self.counter += 1
        token = (self.epoch << 32) | self.counter
        m = self.metas[key]
        assert m is not None
        items = m["inbox"][:MAX_BATCH]
        through = items[-1]["seq"] if items else (m["inbox"][0]["seq"] if m["inbox"] else m["next_seq"]) - 1
        expires = now + self.lease_ttl_ms
        self.leases[key] = {"token": token, "worker": worker, "expires_at": expires, "through_seq": through, "build": build}
        return {
            "entity": entity_of(key),
            "token": token,
            "version": m["version"],
            "items": items,
            "through_seq": through,
            "snapshot_required": False,
            "lease_expires_at": expires,
            "hosted": True,
            "now_ms": now,
        }

    async def poll_inbox(self, b: dict[str, Any]) -> dict[str, Any]:
        key = key_of(b["entity"])
        deadline = time.monotonic() + min(b.get("wait_ms", 0), MAX_WAIT_MS) / 1000
        while True:
            m = await self.ensure(key)
            refuse_ended(key, m)
            if m is None:
                raise Refused("not_found", key)
            now = now_ms()
            lease = self.leases.get(key)
            if lease is None or lease["token"] != b["token"] or lease["expires_at"] <= now:
                raise Refused("stale_lease", "stale lease: the entity was leased to someone else or the server restarted")
            items = [i for i in m["inbox"] if i["seq"] > b["after_seq"]][:MAX_BATCH]
            if items:
                lease["through_seq"] = max(lease["through_seq"], items[-1]["seq"])
            lease["expires_at"] = now + self.lease_ttl_ms
            here = m["pinned_build"] or lease["build"]
            target = self.target_build(key)
            move_to = target if target is not None and target != here else None
            if items or time.monotonic() >= deadline:
                return {"items": items, "lease_expires_at": lease["expires_at"], "move_to": move_to, "now_ms": now}
            await self.wait_change(deadline)

    def release_worker_of(self, key: str, token: int) -> None:
        lease = self.leases.get(key)
        if lease is None or lease["token"] != token:
            return
        worker = lease["worker"]
        for k in [k for k, lease in self.leases.items() if lease["worker"] == worker]:
            del self.leases[k]
            self.mark_ready(k)
        self.gone[worker] = time.monotonic()
        self.notify()

    def publish_ephemeral(self, b: dict[str, Any]) -> int:
        key = key_of(b["entity"])
        lease = self.leases.get(key)
        if lease is None or lease["token"] != b["token"]:
            raise Refused("stale_lease", "stale lease: the entity was leased to someone else or the server restarted")
        m = self.metas[key]
        assert m is not None
        base = (m["next_event_seq"] - 1) << EPH_BITS
        ring = self.ephemeral.setdefault(key, collections.deque(maxlen=EPHEMERAL_CAP))
        cursor = ring[-1]["cursor"] + 1 if ring and ring[-1]["cursor"] > base else base + 1
        if cursor & EPH_MASK == 0:
            raise Refused("too_large", "too many ephemeral events since the last durable one")
        ring.append({"cursor": cursor, "durable": False, "at": now_ms(), "data": b["data"]})
        self.notify()
        return cursor

    async def durable_events(self, key: str, m: dict[str, Any], after_seq: int, limit: int) -> list[dict[str, Any]]:
        first = max(after_seq + 1, m["events_first"])
        stop = min(m["next_event_seq"], first + limit)
        if first >= stop:
            return []
        cache = self.events.get(key)
        if cache and cache[0]["seq"] <= first:
            return [e for e in cache if first <= e["seq"] < stop]
        got = await self.call(key, "events", {"from": first, "to": stop})
        return got

    async def read_events(self, b: dict[str, Any]) -> dict[str, Any]:
        key = key_of(b["entity"])
        after, eph, limit = b.get("after", 0), b.get("include_ephemeral", False), max(1, min(b.get("limit", 1000), 10_000))
        deadline = time.monotonic() + min(b.get("wait_ms", 0), MAX_WAIT_MS) / 1000
        while True:
            m = await self.ensure(key)
            if m is None:
                raise Refused("not_found", key)
            durable = [
                {"cursor": e["seq"] << EPH_BITS, "durable": True, "at": e["at"], "data": e["data"]}
                for e in await self.durable_events(key, m, after >> EPH_BITS, limit)
            ]
            ring = self.ephemeral.get(key) if eph else None
            evs = sorted([*durable, *(e for e in (ring or ()) if e["cursor"] > after)], key=lambda e: e["cursor"])
            evs = [e for e in evs if e["cursor"] > after][:limit]
            page = {
                "events": evs,
                "next": evs[-1]["cursor"] if evs else after,
                "first_available": m["events_first"] << EPH_BITS,
                "ended": m["ended"],
            }
            if evs or m["ended"] is not None or not await self.wait_change(deadline):
                return page

    async def wait_update(self, key: str, update_id: str, wait_ms: int) -> dict[str, Any] | None:
        deadline = time.monotonic() + min(wait_ms, MAX_WAIT_MS) / 1000
        while True:
            m = await self.ensure(key)
            u = (m or {}).get("updates", {}).get(update_id)
            if u is not None and u["status"]["state"] == "done":
                return update_reply(u)
            if not await self.wait_change(deadline):
                return update_reply(u) if u is not None else None

    def liveness(self, deployment: str) -> dict[str, Any]:
        now = now_ms()
        window = 3 * self.lease_ttl_ms
        if self.seen_since is None:
            self.seen_since = now
        t = self.seen.get(deployment)
        if t is not None and now - t <= window:
            return {"state": "active", "last_seen_ms": t}
        if now - self.seen_since < window:
            return {"state": "unknown"}
        if t is not None:
            return {"state": "inactive", "last_seen_ms": t}
        return {"state": "not_found"}


def front(gw: Gateway) -> Starlette:
    def endpoint(fn: Any) -> Any:
        async def handle(request: Request) -> Response:
            try:
                body = await request.json() if request.method == "POST" else {}
                return JSONResponse(await fn(body, request))
            except Refused as r:
                return refused(r.code, r.message)

        return handle

    async def send(b: dict[str, Any], _r: Request) -> Any:
        return await gw.apply(key_of(b["entity"]), {"kind": "send", "action": b["action"], "idempotency_key": b.get("idempotency_key")})

    async def update(b: dict[str, Any], _r: Request) -> Any:
        key = key_of(b["entity"])
        first = await gw.apply(key, {"kind": "update", "action": b["action"], "update_id": b["update_id"]})
        if first["state"] == "done" or not b.get("wait_ms"):
            return first
        return await gw.wait_update(key, b["update_id"], b["wait_ms"]) or first

    async def update_status(request: Request) -> Response:
        q = request.query_params
        key = f"{q['entity_type']}/{q['entity_id']}"
        got = await gw.wait_update(key, request.path_params["id"], int(q.get("wait_ms", 0)))
        return JSONResponse(got) if got is not None else refused("not_found", "unknown update")

    async def commit(b: dict[str, Any], _r: Request) -> Any:
        key = key_of(b["entity"])
        await gw.ensure(key)
        lease = gw.leases.get(key)
        ok = lease is not None and lease["token"] == b["token"] and lease["expires_at"] > now_ms()
        info = {"through_seq": lease["through_seq"], "build": lease["build"]} if ok else None
        return await gw.apply(key, {"kind": "commit", "req": b, "lease": info})

    async def commits(b: dict[str, Any], r: Request) -> Any:
        # The Rust host's batch (`/v1/commits`): each commit accepted or refused on its own, in order.
        results: list[dict[str, Any]] = []
        for req in b["commits"]:
            try:
                results.append({"ok": await commit(req, r)})
            except Refused as e:
                results.append({"err": {"status": Refused.STATUS.get(e.code, 400), "code": e.code, "message": e.message}})
        return {"results": results}

    async def rehydrate(b: dict[str, Any], _r: Request) -> Any:
        key = key_of(b["entity"])
        got = await gw.call(key, "get", {"snap": True})
        m = got["meta"]
        return {"entity": b["entity"], "version": m["version"] if m else 0, "snapshot": got["snap"], "log": []}

    async def view(b: dict[str, Any], _r: Request) -> Any:
        key = key_of(b["entity"])
        got = await gw.call(key, "get", {"snap": True})
        m = got["meta"]
        if m is None:
            return None
        timers = [{"entity": b["entity"], "key": k, "fire_at": t["fire_at"], "action": t["action"]} for k, t in m["timers"].items()]
        return {
            "entity": b["entity"],
            "version": m["version"],
            "inbox": m["inbox"],
            "snapshot": got["snap"],
            "log_len": 0,
            "blocked": None,
            "leased": key in gw.leases,
            "effects": [],
            "timers": timers,
        }

    async def status(b: dict[str, Any], _r: Request) -> Any:
        key = key_of(b["entity"])
        m = await gw.ensure(key)
        if m is None:
            return None
        return {
            "entity": b["entity"],
            "version": m["version"],
            "active": m["active"],
            "leased": key in gw.leases,
            "inbox_len": len(m["inbox"]),
            "ended": m["ended"],
            "failures": m["failures"],
            "paused": m["paused"],
        }

    def admin(kind: str) -> Any:
        async def handle(b: dict[str, Any], _r: Request) -> Any:
            key = key_of(b["entity"])
            await gw.apply(key, {"kind": kind, "reason": b.get("reason", "")})
            return {"ok": True}

        return handle

    async def resolve(b: dict[str, Any], _r: Request) -> Any:
        return await gw.apply(key_of(b["entity"]), {"kind": "resolve", "promise": b["promise"], "value": b.get("value")})

    async def poll(b: dict[str, Any], _r: Request) -> Any:
        return await gw.poll(b)

    async def inbox(request: Request) -> Response:
        b = await request.json()
        work = asyncio.ensure_future(gw.poll_inbox(b))
        if b.get("wait_ms"):

            async def disconnected() -> None:
                while (await request.receive())["type"] != "http.disconnect":
                    pass

            gone = asyncio.ensure_future(disconnected())
            done, _ = await asyncio.wait({work, gone}, return_when=asyncio.FIRST_COMPLETED)
            if work not in done:
                # The owner died mid-poll: release its worker's leases at once (ReleaseIfDropped).
                work.cancel()
                gw.release_worker_of(key_of(b["entity"]), b["token"])
                return Response(status_code=499)
            gone.cancel()
        try:
            return JSONResponse(await work)
        except Refused as r:
            return refused(r.code, r.message)

    async def release(b: dict[str, Any], _r: Request) -> Any:
        key = key_of(b["entity"])
        lease = gw.leases.get(key)
        if lease is not None and lease["token"] == b["token"]:
            del gw.leases[key]
            gw.mark_ready(key)
            gw.notify()
            return {"released": True}
        return {"released": False}

    async def ephemeral(b: dict[str, Any], _r: Request) -> Any:
        await gw.ensure(key_of(b["entity"]))
        return {"cursor": gw.publish_ephemeral(b)}

    async def fail(b: dict[str, Any], _r: Request) -> Any:
        key = key_of(b["entity"])
        lease = gw.leases.get(key)
        leased = lease is not None and lease["token"] == b["token"]
        await gw.apply(key, {"kind": "fail", "error": b.get("error", ""), "leased": leased})
        gw.leases.pop(key, None)
        return {"ok": True}

    async def events_read(b: dict[str, Any], _r: Request) -> Any:
        return await gw.read_events(b)

    async def events_trim(b: dict[str, Any], _r: Request) -> Any:
        await gw.apply(key_of(b["entity"]), {"kind": "trim", "upto": b["upto"]})
        return {"ok": True}

    async def builds(b: dict[str, Any], _r: Request) -> Any:
        known = gw.builds["known"]
        if b.get("current"):
            known.add(b["current"])
            gw.builds["current"] = b["current"]
        ramp = b.get("ramp")
        if ramp:
            known.add(ramp["build"])
        gw.builds["ramp"] = ramp if ramp and ramp["percent"] > 0 else None
        retire = set(b.get("retire") or [])
        known -= retire
        # Unpinning retired builds' entities is durable state: not served by this yardstick.
        for k in list(gw.metas):
            gw.mark_ready(k)
        gw.notify()
        out = {"known": sorted(known)}
        if gw.builds["current"]:
            out["current"] = gw.builds["current"]
        if gw.builds["ramp"]:
            out["ramp"] = gw.builds["ramp"]
        return out

    async def liveness(b: dict[str, Any], _r: Request) -> Any:
        return gw.liveness(b["deployment"])

    async def health(_request: Request) -> Response:
        return JSONResponse({"ok": True, "role": "leader", "backend": "restate"})

    post = ["POST"]
    return Starlette(
        routes=[
            Route("/v1/health", health),
            Route("/v1/send", endpoint(send), methods=post),
            Route("/v1/update", endpoint(update), methods=post),
            Route("/v1/update/{id}", update_status),
            Route("/v1/commit", endpoint(commit), methods=post),
            Route("/v1/commits", endpoint(commits), methods=post),
            Route("/v1/rehydrate", endpoint(rehydrate), methods=post),
            Route("/v1/entity", endpoint(view), methods=post),
            Route("/v1/status", endpoint(status), methods=post),
            Route("/v1/terminate", endpoint(admin("terminate")), methods=post),
            Route("/v1/pause", endpoint(admin("pause")), methods=post),
            Route("/v1/resume", endpoint(admin("resume")), methods=post),
            Route("/v1/delete", endpoint(admin("delete")), methods=post),
            Route("/v1/promises/resolve", endpoint(resolve), methods=post),
            Route("/v1/hosted/poll", endpoint(poll), methods=post),
            Route("/v1/hosted/inbox", inbox, methods=post),
            Route("/v1/hosted/release", endpoint(release), methods=post),
            Route("/v1/hosted/ephemeral", endpoint(ephemeral), methods=post),
            Route("/v1/hosted/fail", endpoint(fail), methods=post),
            Route("/v1/events/read", endpoint(events_read), methods=post),
            Route("/v1/events/trim", endpoint(events_trim), methods=post),
            Route("/v1/builds", endpoint(builds), methods=post),
            Route("/v1/workers/liveness", endpoint(liveness), methods=post),
        ]
    )


async def register(admin: str, deployment_url: str) -> None:
    async with httpx.AsyncClient(timeout=30) as http:
        deadline = time.monotonic() + 30
        while True:
            try:
                r = await http.post(f"{admin}/deployments", json={"uri": deployment_url, "force": True})
                if r.status_code < 300:
                    return
                why = f"{r.status_code} {r.text}"
            except httpx.HTTPError as e:
                why = str(e)
            if time.monotonic() > deadline:
                raise RuntimeError(f"cannot register {deployment_url} with {admin}: {why}")
            await asyncio.sleep(0.2)


async def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--port", type=int, required=True, help="the durable-server HTTP front")
    p.add_argument("--deployment-port", type=int, required=True, help="the Restate deployment (h2c)")
    p.add_argument("--ingress", default="http://127.0.0.1:8080")
    p.add_argument("--admin", default="http://127.0.0.1:9070")
    p.add_argument("--lease-ttl-ms", type=int, default=10_000)
    args = p.parse_args()

    global GATEWAY
    gw = Gateway(args.ingress, args.admin, args.lease_ttl_ms)
    GATEWAY = gw
    shutdown = asyncio.Event()

    def config(port: int) -> HypercornConfig:
        c = HypercornConfig()
        c.bind = [f"127.0.0.1:{port}"]
        c.accesslog = None
        c.keep_alive_timeout = 120
        return c

    deployment = asyncio.ensure_future(serve(restate.app(services=[entity]), config(args.deployment_port), shutdown_trigger=shutdown.wait))
    await register(args.admin, f"http://127.0.0.1:{args.deployment_port}")
    loaded = await gw.load()
    print(json.dumps({"restate_gateway": "ready", "port": args.port, "entities": loaded}), flush=True)
    await asyncio.gather(serve(front(gw), config(args.port), shutdown_trigger=shutdown.wait), deployment)


if __name__ == "__main__":
    asyncio.run(main())
