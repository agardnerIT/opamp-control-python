#!/usr/bin/env python3
"""Step 3 — the same sampler, but the rules now arrive over OpAMP.

The `if` cascade is identical to step 2. The difference: percentages and
always-keep lists are not constants — they live in a shared LiveRules object
that a background OpAMP client replaces whenever the server pushes a new
`sampler.rules.json`. Every span creation re-reads the current rules, so a
pushed change is visible on the very next trace, no restart.

The app also always EMITS every log level (DEBUG included) — the capture
dial lives in RulesLoggingHandler, driven by the same rules: a severity
table (ERROR 100% / INFO 1% / DEBUG 0%). Trace coupling is opt-in (off by
default): when enabled, every log line on a kept trace rides along — a P1
developer gets the full depth regardless of the severity table.

Runs continuously until Ctrl+C so there is traffic to observe while you
change rules on the control page. Console prints rules and a kept/dropped
tally every REPORT_EVERY seconds.
"""
import json
import logging
import os
import random
import time
from contextvars import ContextVar
from datetime import datetime

from opentelemetry import trace
from opentelemetry.trace import get_current_span
from opentelemetry.trace.span import SpanContext
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk._logs import LoggerProvider, LoggingHandler
from opentelemetry.sdk._logs.export import SimpleLogRecordProcessor
from opentelemetry.exporter.otlp.proto.http._log_exporter import OTLPLogExporter
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.sampling import Decision, SamplingResult, Sampler
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter

from opamp_link import DEFAULT_RULES, LiveRules, OpAMPSamplerLink

OPAMP_WS_URL = os.getenv("OPAMP_WS_URL", "ws://127.0.0.1:7777/agent")
REPORT_EVERY = 5.0   # seconds between console tallies
current_route: ContextVar = ContextVar("current_route", default=None)   # request-context stand-in


# --------------------------------------------------------------------------
# THE SAMPLER — same cascade as step 2, rules read live at every span creation.
# --------------------------------------------------------------------------
def _by_trace_id(trace_id: int, percentage: float) -> bool:
    return (trace_id % 10_000) < percentage * 100


def _bucket(attributes: dict, rules: dict) -> str:
    """Which rule-table row does this trace match? Route + attributes decide."""
    route = attributes.get("http.route")
    if route == "/checkout":
        if attributes.get("user.tier") == "vip":
            return "checkout-vip"
        big = (attributes.get("order.value_usd") or 0) >= rules.get("checkout_big_min_usd", 10_000)
        return "checkout-big" if big else "checkout-small"
    if route == "/search":
        return "search"
    if route == "/admin/refund":
        return "admin-refund"
    return "default"


def _result(decision, rule, probability, attributes):
    merged = dict(attributes or {})  # forward creation attributes, never lose them
    if rule:
        merged["sampling.rule"] = rule
        merged["sampling.probability"] = probability
    return SamplingResult(decision, merged)


class RulesLoggingHandler(LoggingHandler):
    """The log capture dial. The app emits every level; this decides what's kept.

    Two live rules, read fresh on every record:
    1. keep_all_on_kept_trace — every log on a kept trace rides along, all
       depths (the P1 story: an error trace arrives with its DEBUG lines).
    2. logs.pct — severity table for logs on dropped traces, so an ERROR on
       a 1%-sampled trace is still captured on its own.
    3. logs.route_pct — the incident dial: route -> severity -> %, winning
       over the severity table for that route only (e.g. /checkout DEBUG 5).
    """

    def __init__(self, live_rules, link, window_tally, logger_provider):
        super().__init__(level=logging.DEBUG, logger_provider=logger_provider)   # accept every level, always
        self.live = live_rules
        self.link = link
        self.window = window_tally

    def emit(self, record: logging.LogRecord):
        rules = (self.live.get().get("logs") or {})
        sev = "WARN" if record.levelname == "WARNING" else record.levelname
        ctx = get_current_span().get_span_context()
        on_kept = ctx.is_valid and bool(ctx.trace_flags.sampled)
        route = None   # set when the route dial (not the severity table) decides
        via_trace = bool(rules.get("keep_all_on_kept_trace", False)) and on_kept
        if via_trace:
            kept = True
        else:
            pct = (rules.get("pct") or {}).get(sev, 0)
            route = current_route.get()   # child spans carry no http.route — read request context
            route_rule = (rules.get("route_pct") or {}).get(route) if route else None
            if route_rule and sev in route_rule:   # incident dial wins for its route
                pct = route_rule[sev]
            else:
                route = None
            kept = pct >= 100 or (
                pct > 0 and _by_trace_id(ctx.trace_id if ctx.is_valid else 0, pct))
        self.link.record_log(sev, kept, via_trace, route)
        side = self.window.setdefault("kept" if kept else "dropped", {})
        side[sev] = side.get(sev, 0) + 1
        if kept:
            super().emit(record)   # straight into the OTLP log pipeline


class CheckoutRulesSampler(Sampler):
    def __init__(self, live_rules: LiveRules):
        self.live = live_rules

    def should_sample(self, parent_context, trace_id, name, kind=None,
                      attributes=None, links=None, trace_state=None):
        attributes = attributes or {}
        rules = self.live.get()  # fresh on every decision — this is the whole trick

        # Parent already decided? Honour it, never re-roll.
        pctx: SpanContext = get_current_span(parent_context).get_span_context()
        if pctx.is_valid:
            keep = bool(pctx.trace_flags.sampled)
            return _result(
                Decision.RECORD_AND_SAMPLE if keep else Decision.DROP,
                None, None, attributes)

        # Every bucket is a plain percentage — production can gate anything.
        bucket = _bucket(attributes, rules)
        pct = rules.get("pct", {}).get(bucket, 0)
        if pct > 0 and _by_trace_id(trace_id, pct):
            return _result(Decision.RECORD_AND_SAMPLE, bucket, pct / 100, attributes)
        return _result(Decision.DROP, "drop", 0.0, attributes)

    def get_description(self) -> str:
        r = self.live.get()
        pcts = ", ".join(f"{k}={v}%" for k, v in r.get("pct", {}).items())
        return f"pcts[{pcts}] big >= ${r['checkout_big_min_usd']} | else drop"


# --------------------------------------------------------------------------
# WIRING
# --------------------------------------------------------------------------
endpoint = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:4319")
resource = Resource.create({"service.name": "checkout-demo"})
live_rules = LiveRules()
link = OpAMPSamplerLink(OPAMP_WS_URL, live_rules)

sampler = CheckoutRulesSampler(live_rules)
tp = TracerProvider(resource=resource, sampler=sampler)
tp.add_span_processor(SimpleSpanProcessor(
    OTLPSpanExporter(endpoint=f"{endpoint}/v1/traces")))
trace.set_tracer_provider(tp)
tracer = trace.get_tracer("checkout-demo")

log_window = {}   # per REPORT_EVERY window: {"kept": {sev: n}, "dropped": {sev: n}}
lp = LoggerProvider(resource=resource)
lp.add_log_record_processor(SimpleLogRecordProcessor(
    OTLPLogExporter(endpoint=f"{endpoint}/v1/logs")))
app_logger = logging.getLogger("checkout-demo")
app_logger.setLevel(logging.DEBUG)   # the app always EMITS every level...
app_logger.propagate = False
app_logger.addHandler(RulesLoggingHandler(live_rules, link, log_window, lp))  # ...capture is the dial


def log(msg):
    print(f"{datetime.now().strftime('%H:%M:%S')} {msg}", flush=True)


# --------------------------------------------------------------------------
# WORKLOAD — continuous: one checkout, one search, one refund, one VIP per
# round (every kind keeps appearing), plus random small variation, forever.
# --------------------------------------------------------------------------
rng = random.Random(42)
children = ("inventory.reserve", "payment.authorize", "db.orders.insert")


def one_trace(route, method, tier, order_value):
    tok = current_route.set(route)   # the log dial reads this; spans don't propagate http.route
    attrs = {"http.route": route, "http.request.method": method,
             "user.tier": tier}
    if route == "/checkout":
        attrs["order.value_usd"] = order_value
    with tracer.start_as_current_span(f"{method} {route}", attributes=attrs) as root:
        sampled = bool(root.get_span_context().trace_flags.sampled)
        rule = root.attributes.get("sampling.rule") if sampled else "drop"
        app_logger.info(f"{method} {route} accepted (tier={tier})")
        if route == "/checkout":
            app_logger.debug(f"cart validated: {rng.randint(1, 4)} items, idempotency key ok")
        elif route == "/search":
            app_logger.debug(f"query parsed: {rng.randint(1, 3)} terms, cache miss")
        for child in children:
            with tracer.start_as_current_span(child):
                app_logger.debug(f"{child}: started")
                if child == "payment.authorize" and rng.random() < 0.18:
                    app_logger.warning("payment.authorize slow: gateway responded in 2.4s")
                    app_logger.error("payment gateway timeout after 3 retries — trace flagged")
                    app_logger.debug(f"retry budget exhausted: {rng.randint(2, 3)} attempts, circuit open")
                else:
                    app_logger.debug(f"{child}: finished")
    link.record(sampled, rule)
    current_route.reset(tok)
    return sampled, rule


log(f"sampler={sampler.get_description()}")
log(f"exporting spans via OTLP/HTTP POST {endpoint}/v1/traces")
log(f"OpAMP control at {OPAMP_WS_URL} — rules: {json.dumps(live_rules.get())}")

round_no = 0
last_report = time.time()
tally = {"kept": 0, "dropped": 0, "kept_by_rule": {}}
while True:
    round_no += 1
    for sampled, rule in (
        one_trace("/checkout", "POST", "free", rng.randint(8_000, 15_000)),  # straddles the big threshold
        one_trace("/checkout", "POST", "free", rng.randint(20, 499)),
        one_trace("/search", "GET", "free", 0),
        one_trace("/admin/refund", "POST", "free", rng.randint(20, 499)),
        one_trace("/checkout", "POST", "vip", rng.randint(20, 499)),
    ):
        tally["kept" if sampled else "dropped"] += 1
        if sampled:
            tally["kept_by_rule"][rule] = tally["kept_by_rule"].get(rule, 0) + 1
    if time.time() - last_report >= REPORT_EVERY:
        last_report = time.time()
        kept = tally["kept"]
        total = kept + tally["dropped"]
        rules_str = ", ".join(f"{k} x{v}" for k, v in sorted(tally["kept_by_rule"].items())) or "none"
        lk, ld = log_window.get("kept", {}), log_window.get("dropped", {})
        logs_str = " ".join(
            f"{s} {lk.get(s, 0)}/{lk.get(s, 0) + ld.get(s, 0)}"
            for s in ("ERROR", "WARN", "INFO", "DEBUG"))
        log(f"last {REPORT_EVERY:.0f}s: traces kept {kept}/{total} ({100 * kept / total:.0f}%) "
            f"by rule: {rules_str} | logs kept/seen {logs_str} | sampler={sampler.get_description()}")
        tally = {"kept": 0, "dropped": 0, "kept_by_rule": {}}
        log_window.clear()
    time.sleep(0.05)  # on-camera tick rate
