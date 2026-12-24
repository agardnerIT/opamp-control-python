#!/usr/bin/env python3
"""opamp_link — a minimal OpAMP client that lets the sampler be controlled remotely.

Speaks standard OpAMP over one WebSocket: sends an AgentToServer on connect
(who we are, what we accept), receives ServerToAgent with an AgentRemoteConfig
containing one config file, `sampler.rules.json`. The file body is plain JSON
of the sampler's rule table. On change we swap the live rules object (the
sampler reads it on every span creation) and reply with RemoteConfigStatus
APPLIED + the config hash, so the server never re-pushes the same config.

Kept/dropped counters flow back as a CustomMessage (capability
io.agardnerit.samplerdemo.stats) so the control page can show sampling moving.

Reconnects forever with backoff; nothing here is required for the sampler to
work — it is a control channel, not a dependency.
"""
import json
import threading
import time
import uuid

from proto import opamp_pb2

# opamp.proto capability bits (AgentCapabilities enum)
ACCEPTS_REMOTE_CONFIG = 0x02
REPORTS_STATUS = 0x01
REPORTS_EFFECTIVE_CONFIG = 0x04

STATS_CAPABILITY = "io.agardnerit.samplerdemo.stats"
CONFIG_FILE = "sampler.rules.json"

# Every traffic bucket is a plain percentage — no always-keep special cases.
# Production baseline: capture 1% of everything, drop the rest.
# Logs are the second table: severity decides the baseline (errors always
# captured, debug costs nothing). keep_all_on_kept_trace is the opt-in
# trace coupling: when ON, every DEBUG line on a kept trace rides along
# (the P1-depth story) — OFF by default so the severity table alone decides.
# route_pct is the incident dial: route -> severity -> %, overriding the
# severity table for that route only (e.g. /checkout DEBUG 5 during an incident).
DEFAULT_RULES = {
    "checkout_big_min_usd": 10_000,
    "pct": {
        "checkout-big": 1,
        "checkout-small": 1,
        "checkout-vip": 1,
        "search": 1,
        "admin-refund": 1,
        "default": 0,
    },
    "logs": {
        "keep_all_on_kept_trace": False,
        "pct": {"ERROR": 100, "WARN": 100, "INFO": 1, "DEBUG": 0},
        "route_pct": {},
    },
}


class LiveRules:
    """Thread-safe container the sampler reads and OpAMP writes."""

    def __init__(self):
        self._rules = dict(DEFAULT_RULES)
        self.version = 0          # bumped on every remote change
        self.last_source = "code defaults"

    def get(self):
        return self._rules

    def replace(self, rules, source):
        self._rules = rules
        self.version += 1
        self.last_source = source
        return self._rules


class OpAMPSamplerLink:
    def __init__(self, url, live_rules, on_log=print):
        self.url = url
        self.live = live_rules
        self.on_log = on_log
        self.instance_uid = uuid.uuid4().bytes
        self.sequence_num = 0
        # the newest thing we have applied, echoed in RemoteConfigStatus
        self.applied_hash = b""
        self.stats = {"kept": 0, "dropped": 0, "kept_by_rule": {}}
        self._ws = None
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    # ---- stats (called by the workload) --------------------------------
    def record(self, kept, rule):
        if kept:
            self.stats["kept"] += 1
            self.stats["kept_by_rule"][rule] = self.stats["kept_by_rule"].get(rule, 0) + 1
        else:
            self.stats["dropped"] += 1

    def record_log(self, severity: str, kept: bool, via_trace: bool = False,
                   route: str | None = None):
        """Log capture tally, per severity (and per route when the route dial decides)."""
        logs = self.stats.setdefault("logs", {"kept": 0, "dropped": 0,
                                              "kept_by_sev": {}, "dropped_by_sev": {}})
        key = "kept" if kept else "dropped"
        logs[key] += 1
        by = logs[f"{key}_by_sev"]
        by[severity] = by.get(severity, 0) + 1
        if route is not None:
            by_route = logs.setdefault(f"{key}_by_route", {})
            by_route[route] = by_route.get(route, 0) + 1
        if kept and via_trace:
            logs["kept_via_trace"] = logs.get("kept_via_trace", 0) + 1

    # ---- the OpAMP loop -------------------------------------------------
    def _next_msg(self, **fields):
        """AgentToServer with the always-on fields."""
        self.sequence_num += 1
        return opamp_pb2.AgentToServer(
            instance_uid=self.instance_uid,
            sequence_num=self.sequence_num,
            capabilities=ACCEPTS_REMOTE_CONFIG | REPORTS_STATUS | REPORTS_EFFECTIVE_CONFIG,
            **fields)

    def _describe(self):
        desc = opamp_pb2.AgentDescription()
        for key, value in {
            "service.name": "net.agardner.checkout-demo",
            "service.version": "step3",
        }.items():
            attr = desc.identifying_attributes.add()
            attr.key = key
            attr.value.string_value = value
        caps = desc.non_identifying_attributes.add()
        caps.key = "sampler.description"
        caps.value.string_value = "CheckoutRulesSampler (rules from OpAMP)"
        custom = opamp_pb2.CustomCapabilities(capabilities=[STATS_CAPABILITY])
        return self._next_msg(agent_description=desc, custom_capabilities=custom)

    def _run(self):
        import websockets

        first = True
        while True:
            try:
                import asyncio

                async def session():
                    nonlocal first
                    async with websockets.connect(self.url) as ws:
                        await ws.send(self._describe().SerializeToString())
                        if first:
                            self.on_log(f"OpAMP: connected to {self.url} (instance {self.instance_uid.hex()[:12]})")
                            first = False
                        else:
                            self.on_log(f"OpAMP: reconnected to {self.url}")
                        # anything we hold but the server does not know we applied
                        if self.applied_hash:
                            await ws.send(self._status().SerializeToString())
                        last_stats = 0.0
                        while True:
                            now = time.time()
                            if now - last_stats >= 2.0:
                                last_stats = now
                                await ws.send(self._stats_msg().SerializeToString())
                            # one frame in, reply out; server pushes configs here.
                            # timeout only means "nothing arrived this second" — not a break.
                            try:
                                frame = await asyncio.wait_for(ws.recv(), timeout=1.0)
                            except asyncio.TimeoutError:
                                continue
                            reply = self._handle(opamp_pb2.ServerToAgent.FromString(frame))
                            if reply is not None:
                                await ws.send(reply.SerializeToString())

                asyncio.run(session())
            except Exception as exc:                      # noqa: BLE001 — demo: keep retrying
                self.on_log(f"OpAMP: disconnected ({exc.__class__.__name__}), retrying in 3s")
                time.sleep(3)

    def _handle(self, server_msg):
        rc = server_msg.remote_config
        if not rc.HasField("config"):
            return None
        file_name, cfg = next(iter(rc.config.config_map.items()))
        body = cfg.body.decode()
        try:
            rules = json.loads(body)
        except json.JSONDecodeError as exc:
            self.on_log(f"OpAMP: config {file_name} is not valid JSON: {exc}")
            self.applied_hash = rc.config_hash
            return self._status(status=opamp_pb2.RemoteConfigStatuses_FAILED, error=str(exc))
        self.applied_hash = rc.config_hash
        if rules == self.live.get():
            return None   # same rules we already run — don't re-log
        applied = self.live.replace(rules, f"OpAMP ({self.url})")
        self.on_log(f"OpAMP: applied new rules -> {json.dumps(applied)}")
        return self._status()

    def _status(self, status=opamp_pb2.RemoteConfigStatuses_APPLIED, error=""):
        st = opamp_pb2.RemoteConfigStatus(
            last_remote_config_hash=self.applied_hash,
            status=status,
            error_message=error,
        )
        eff = opamp_pb2.EffectiveConfig(
            config_map=opamp_pb2.AgentConfigMap(
                config_map={CONFIG_FILE: opamp_pb2.AgentConfigObject(
                    body=json.dumps(self.live.get()).encode(),
                    content_type="application/json")}
            ))
        return self._next_msg(remote_config_status=st, effective_config=eff)

    def _stats_msg(self):
        msg = opamp_pb2.CustomMessage(
            capability=STATS_CAPABILITY,
            type="sampling_stats",
            data=json.dumps(self.stats).encode(),
        )
        return self._next_msg(custom_message=msg)
