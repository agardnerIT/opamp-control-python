#!/usr/bin/env python3
"""Counting receiver + dashboard for the custom-sampler video.

Dashboard layout tells the step story top-down: traces received,
spans per trace, a waterfall of the most
recent traces (root span on top, child spans indented under it — a
root-only trace is unmistakable in step 1), an operations table
(child operations sit at 0 in step 1), kept roots by `sampling.rule`,
and kept checkouts split VIP / big (>= $10,000) / small (< $10,000). The
rules panel is the tuning readout: adjust the cascade by watching
it move.

OTLP/HTTP protobuf in (the Python SDK default), JSON tolerated. One
process, no dependencies beyond opentelemetry-proto. Reset between takes
via the dashboard button or POST /reset.
"""
import json, os, threading, time
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HOST = os.getenv("RECEIVER_HOST", "127.0.0.1")
PORT = int(os.getenv("RECEIVER_PORT", "4319"))
EXPECTED_SPANS = int(os.getenv("EXPECTED_SPANS_PER_TRACE", "4"))
MAX_RECENT_TRACES = int(os.getenv("MAX_RECENT_TRACES", "6"))

state = {"traces": set(), "spans": 0, "per_trace": {},
         "operations": {}, "rules": {}, "checkout_types": {},
         "recent": {}}  # trace_id -> [span dicts], insertion-ordered
log_state = {"sev": {}, "total": 0}  # kept-log counters by severity name
trace_logs = {}                      # trace_id -> [{sev, msg}], bounded like "recent"
recent_logs = deque(maxlen=400)      # newest kept logs: {sev, msg, trace_id}
arrivals = deque()  # monotonic wall-clock times of first sight of each trace id
ARRIVAL_WINDOW = 60.0  # seconds of arrival history shown on the rate chart
lock = threading.Lock()


def sev_name(number: int) -> str:
    """OTel SeverityNumber 1-24 band -> the name the demo rules use."""
    if 1 <= number <= 4: return "TRACE"
    if number <= 8: return "DEBUG"
    if number <= 12: return "INFO"
    if number <= 16: return "WARN"
    if number <= 20: return "ERROR"
    if number <= 24: return "FATAL"
    return "UNSET"

PAGE = """<!doctype html><meta charset=utf-8><title>Custom sampler receiver</title>
<style>
 body{background:#0b0e13;color:#e8edf5;font-family:system-ui,sans-serif;margin:40px}
 h1{font-size:20px;letter-spacing:.12em;text-transform:uppercase;color:#8ea3c0}
 .big{font-size:180px;line-height:1;font-weight:800;font-variant-numeric:tabular-nums}
 .flash{color:#3ddc84}
 .sub{font-size:34px;color:#8ea3c0;font-variant-numeric:tabular-nums}
 .sub b{color:#e8edf5}
 .panel{margin-top:26px;font-size:24px;color:#8ea3c0;font-variant-numeric:tabular-nums}
 .panel h2{font-size:17px;letter-spacing:.12em;text-transform:uppercase;color:#8ea3c0;margin:0 0 8px}
 .panel b{color:#e8edf5}
 table.ops{border-collapse:collapse;font-size:22px}
 table.ops th{color:#8ea3c0;font-size:15px;letter-spacing:.1em;text-transform:uppercase;text-align:left;padding:6px 18px 6px 0;border-bottom:1px solid #33415c}
 table.ops td{color:#e8edf5;padding:6px 18px 6px 0;border-bottom:1px solid #1b2434}
 table.ops td.num,table.ops th.num{text-align:right;padding-right:0}
 .bad{color:#ff7b72 !important}
 .good{color:#3ddc84 !important}
 .trace{margin:0 0 18px;max-width:980px}
 .tracehead{font-size:19px;color:#8ea3c0;margin:4px 0 6px}
 .wrow{display:grid;grid-template-columns:240px 1fr 76px;gap:10px;align-items:center;font-size:17px;margin:3px 0}
 .wlabel{white-space:nowrap;overflow:hidden;text-overflow:ellipsis;color:#e8edf5}
 .wtrack{position:relative;height:14px;background:#141a26;border-radius:3px}
 .wbar{position:absolute;top:0;height:100%;min-width:3px;border-radius:3px;background:#58a6ff}
 .wbar.child{background:#3ddc84}
 .wdur{color:#8ea3c0;font-size:14px;text-align:right}
 .lrow{display:flex;gap:10px;align-items:baseline;font-size:15px;margin:2px 0 2px 20px;color:#c8d4e6;font-family:ui-monospace,monospace}
 .sev{font-size:11px;font-weight:700;letter-spacing:.08em;padding:1px 7px;border-radius:4px;flex:0 0 auto}
 .sev-ERROR{background:#5a1d1d;color:#ff7b72}
 .sev-WARN{background:#4a3a10;color:#f2cc60}
 .sev-INFO{background:#12314e;color:#58a6ff}
 .sev-DEBUG{background:#1c2740;color:#8ea3c0}
 .lhead{font-size:15px;color:#8ea3c0;margin:6px 0 4px 20px}
 .rateNum{font-size:40px;color:#8ea3c0;font-variant-numeric:tabular-nums}
 .rateNum b{color:#e8edf5}
 .spark{display:flex;align-items:flex-end;gap:2px;height:96px;margin-top:14px;max-width:980px}
 .spark div{flex:1;background:#58a6ff;border-radius:2px 2px 0 0;min-width:2px}
 .spark div:last-child{background:#3ddc84}   /* newest second glows green */
 button{background:#1b2434;color:#e8edf5;border:1px solid #33415c;border-radius:8px;
        padding:10px 18px;font-size:16px;cursor:pointer;margin-top:28px}
</style>
<h1>Custom sampler &mdash; traces received</h1>
<div class=big id=traces>0</div>
<div class=sub><b id=spans>0</b> spans <span id=perTrace></span></div>
<div class=panel><h2>Trace arrival rate &mdash; traces received here per second, last 60s</h2><div class=rateNum><b id=rate10>0</b> in the last 10s &nbsp;&middot;&nbsp; <b id=rateMin>0</b>/min</div><div class=spark id=spark></div></div>
<div class=panel><h2>Recent traces &mdash; waterfall</h2><div style='font-size:17px;margin-bottom:10px'>newest first &middot; root span on top, child spans indented under it</div><div id=waterfall>none yet</div></div>
<div class=panel><h2>Logs received &mdash; by severity</h2><div id=logsev>none yet</div><div class=lhead style="margin-left:0">newest kept lines:</div><div id=logfeed>none yet</div></div>
<div class=panel><h2>Span operations received</h2><div id=operations></div></div>
<div class=panel><h2>Kept roots by sampling.rule</h2><div id=rules>none yet</div></div>
<div class=panel><h2>Kept checkouts by type</h2><div id=checkouts>none yet</div></div>
<button onclick="fetch('/reset',{method:'POST'})">Reset counters</button>
<script>
let prev=-1;
const esc=s=>s.replace(/[&<>"]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));
setInterval(async()=>{
  const s=await (await fetch('/api/stats')).json();
  const el=document.getElementById('traces');
  el.textContent=s.traces; el.className='big'+(s.traces!==prev?' flash':''); prev=s.traces;
  setTimeout(()=>el.className='big',180);
  document.getElementById('spans').textContent=s.spans;
  const expected=s.expected_spans||4;
  document.getElementById('perTrace').innerHTML=s.traces
    ? '&mdash; '+(s.spans/s.traces).toFixed(1).replace(/\\.0$/,'')+' per trace (a complete trace has '+expected+')'
    : '';
  const fmtDur=ns=>{ if(ns<1000) return ns+'ns'; const us=ns/1000; if(us<1000) return Math.round(us)+'\u00b5s'; const ms=us/1000; return ms<1000 ? ms.toFixed(2)+'ms' : (ms/1000).toFixed(2)+'s'; };
  const recent=s.recent_traces||[];
  document.getElementById('waterfall').innerHTML=recent.length ? recent.map(t=>{
    const spans=t.spans||[];
    const byId={}; spans.forEach(sp=>{byId[sp.span_id]=sp;});
    const depth=sp=>{ let d=0,cur=sp,guard=0; while(cur.parent_span_id && byId[cur.parent_span_id] && guard++<10){ d++; cur=byId[cur.parent_span_id]; } return d; };
    const sorted=[...spans].sort((a,b)=>a.start-b.start || depth(a)-depth(b));
    const t0=Math.min(...sorted.map(x=>x.start)), t1=Math.max(...sorted.map(x=>x.end));
    const spanDur=Math.max(t1-t0,1);
    const complete=spans.length===expected;
    const head='<div class=tracehead>trace '+esc(t.trace_id.slice(0,8))+' \u00b7 <span class='+(complete?'good':'bad')+'>'+spans.length+' of '+expected+' spans'+(complete?' \u2014 complete':' \u2014 incomplete')+'</span></div>';
    const rows=sorted.map(sp=>{
      const d=depth(sp), left=((sp.start-t0)/spanDur*100).toFixed(2), w=Math.max((sp.end-sp.start)/spanDur*100,0.8).toFixed(2);
      return '<div class=wrow><div class=wlabel style="padding-left:'+(d*20)+'px">'+esc(sp.name)+'</div><div class=wtrack><div class="wbar'+(d?' child':'')+'" style="left:'+left+'%;width:'+w+'%"></div></div><div class=wdur>'+fmtDur(Math.max(sp.end-sp.start,0))+'</div></div>';
    }).join('');
    const logs=(t.logs||[]).slice().reverse();
    const logHtml=logs.length
      ? '<div class=lhead>'+logs.length+' log line(s) arrived with this trace:</div>'+logs.map(l=>
          '<div class=lrow><span class="sev sev-'+esc(l.sev)+'">'+esc(l.sev)+'</span><span>'+esc(l.msg)+'</span></div>').join('')
      : '';
    return '<div class=trace>'+head+rows+logHtml+'</div>';
  }).join('') : 'none yet';
  const b=s.rate_buckets||[];
  const mx=Math.max(...b,1);
  document.getElementById('spark').innerHTML=b.map(v=>'<div style="height:'+Math.max(v/mx*100, v?2:0.6)+'%" title="'+v+' trace(s)"></div>').join('');
  document.getElementById('rate10').textContent=s.traces_last_10s||0;
  document.getElementById('rateMin').textContent=s.traces_per_min||0;
  const ls=s.logs||{};
  const sevOrder=['ERROR','WARN','INFO','DEBUG','FATAL','TRACE','UNSET'];
  const sevRows=sevOrder.map(sv=>{
    const n=(ls.by_sev||{})[sv]||0;
    return '<div style="font-size:22px;'+(n?'':'opacity:.35')+'"><b>'+n+
      '</b> <span style="color:#8ea3c0">'+sv+' kept</span></div>';
  }).join('');
  document.getElementById('logsev').innerHTML=sevRows+
    '<div class=muted style="font-size:16px">'+ls.total+' log lines total</div>';
  document.getElementById('logfeed').innerHTML=(s.recent_logs||[]).map(l=>
    '<div class=lrow><span class="sev sev-'+esc(l.sev)+'">'+esc(l.sev)+'</span><span>'+esc(l.msg)+'</span></div>').join('')||'none yet';
  const coOrder=['VIP checkouts','Big checkouts (order \u2265 $10,000)','Small checkouts (order < $10,000)','Checkouts \u2014 no order value (type unknown)'];
  const cos=coOrder.filter(k=>(s.checkout_types||{})[k]).map(k=>[k,s.checkout_types[k]]);
  document.getElementById('checkouts').innerHTML=cos.length
    ? '<table class=ops><thead><tr><th>Checkout type</th><th class=num>Kept</th></tr></thead><tbody>'+
      cos.map(([k,v])=>'<tr><td>'+esc(k)+'</td><td class=num>'+v+'</td></tr>').join('')+
      '</tbody></table>'
    : 'none yet';
  const rules=Object.entries(s.rules).sort((a,b)=>b[1]-a[1]);
  document.getElementById('rules').innerHTML=rules.length
    ? rules.map(([k,v])=>'<b>'+esc(k)+'</b> \\u00d7'+v).join(' &nbsp;&middot;&nbsp; ')
    : 'none yet';
  const childOps=['inventory.reserve','payment.authorize','db.orders.insert'];
  const opsAll=s.operations||{};
  const rootOps=Object.entries(opsAll).filter(([k])=>!childOps.includes(k)).sort((a,b)=>b[1]-a[1]||a[0].localeCompare(b[0]));
  const opRows=rootOps.map(([k,v])=>'<tr><td>'+esc(k)+'</td><td class=num>'+v+'</td></tr>').join('')+
    childOps.map(k=>'<tr><td>'+esc(k)+'</td><td class=num>'+(opsAll[k]||0)+'</td></tr>').join('');
  document.getElementById('operations').innerHTML=
    '<table class=ops><thead><tr><th>Operation</th><th class=num>Received</th></tr></thead><tbody>'+opRows+'</tbody></table>';
},250);
</script>"""


def record(spans_info):
    """spans_info: (trace_id_hex, is_root, span_name, attrs_dict,
    span_id_hex, parent_span_id_hex, start_unix_nano, end_unix_nano)."""
    with lock:
        now = time.time()
        state["spans"] += len(spans_info)
        for tid, is_root, name, attrs, span_id, parent_id, start_ns, end_ns in spans_info:
            if tid not in state["traces"]:
                arrivals.append(now)   # rate chart: purely when traces arrive here
            state["traces"].add(tid)
            entry = state["per_trace"].setdefault(tid, {"spans": 0, "root": False})
            entry["spans"] += 1
            state["operations"][name] = state["operations"].get(name, 0) + 1
            recent = state["recent"].setdefault(tid, [])
            recent.append({"name": name, "span_id": span_id,
                           "parent_span_id": parent_id,
                           "start": start_ns, "end": end_ns})
            while len(state["recent"]) > MAX_RECENT_TRACES:
                state["recent"].pop(next(iter(state["recent"])))
            if is_root:
                entry["root"] = True
                rule = attrs.get("sampling.rule", "(no sampling.rule set)")
                state["rules"][rule] = state["rules"].get(rule, 0) + 1
                if name.endswith("/checkout"):
                    value = attrs.get("order.value_usd")
                    if attrs.get("user.tier") == "vip":
                        ctype = "VIP checkouts"
                    elif value is None:
                        ctype = "Checkouts \u2014 no order value (type unknown)"
                    elif value >= 10_000:
                        ctype = "Big checkouts (order \u2265 $10,000)"
                    else:
                        ctype = "Small checkouts (order < $10,000)"
                    state["checkout_types"][ctype] = state["checkout_types"].get(ctype, 0) + 1
        total = len(state["traces"])
    print(f"  +{len(spans_info)} span(s) -> traces_received={total}", flush=True)


def record_logs(logs_info):
    """logs_info: (severity_name, body, trace_id_hex) tuples of kept logs."""
    with lock:
        log_state["total"] += len(logs_info)
        for sev, msg, tid in logs_info:
            log_state["sev"][sev] = log_state["sev"].get(sev, 0) + 1
            recent_logs.append({"sev": sev, "msg": msg, "trace_id": tid})
            if tid in state["recent"]:
                lines = trace_logs.setdefault(tid, [])
                lines.append({"sev": sev, "msg": msg})
                del lines[:-12]   # waterfall shows the newest dozen per trace
    print(f"  +{len(logs_info)} log(s) -> logs_received={log_state['total']}", flush=True)


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def _send(self, code, body=b"", ctype="application/x-protobuf"):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if body:
            self.wfile.write(body)

    def do_POST(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        if self.path == "/reset":
            with lock:
                arrivals.clear()
                state.update(traces=set(), spans=0, per_trace={},
                             operations={}, rules={}, checkout_types={},
                             recent={})
                log_state.update(sev={}, total=0)
                recent_logs.clear()
                trace_logs.clear()
            print("  counters reset", flush=True)
            return self._send(200, b"{}", "application/json")
        if self.path == "/v1/logs" and body:
            infos = []
            if "json" in (self.headers.get("Content-Type") or ""):
                for rl in json.loads(body).get("resourceLogs", []):
                    for sl in rl.get("scopeLogs", []):
                        for lr in sl.get("logRecords", []):
                            infos.append((lr.get("severityText") or sev_name(int(lr.get("severityNumber") or 0)),
                                          str(lr.get("body") or {}), lr.get("traceId", "")))
                resp = b"{}"
            else:
                from opentelemetry.proto.collector.logs.v1.logs_service_pb2 \
                    import ExportLogsServiceRequest, ExportLogsServiceResponse
                req = ExportLogsServiceRequest(); req.ParseFromString(body)
                for rl in req.resource_logs:
                    for sl in rl.scope_logs:
                        for lr in sl.log_records:
                            sev = lr.severity_text or sev_name(lr.severity_number)
                            msg = lr.body.string_value if lr.body.HasField("string_value") \
                                else str(lr.body)
                            infos.append((sev, msg, lr.trace_id.hex()))
                resp = ExportLogsServiceResponse().SerializeToString()
            if infos:
                record_logs(infos)
            return self._send(200, resp)
        if self.path != "/v1/traces" or not body:
            return self._send(200)
        infos = []
        if "json" in (self.headers.get("Content-Type") or ""):
            for rs in json.loads(body).get("resourceSpans", []):
                for ss in rs.get("scopeSpans", []):
                    for sp in ss.get("spans", []):
                        attrs = {a["key"]: list(a["value"].values())[0]
                                 for a in sp.get("attributes", [])}
                        infos.append((sp["traceId"], not sp.get("parentSpanId"),
                                      sp.get("name", "?"), attrs,
                                      sp.get("spanId", ""), sp.get("parentSpanId", ""),
                                      int(sp.get("startTimeUnixNano") or 0),
                                      int(sp.get("endTimeUnixNano") or 0)))
            resp = b"{}"
        else:
            from opentelemetry.proto.collector.trace.v1.trace_service_pb2 \
                import ExportTraceServiceRequest, ExportTraceServiceResponse
            req = ExportTraceServiceRequest(); req.ParseFromString(body)
            for rs in req.resource_spans:
                for ss in rs.scope_spans:
                    for sp in ss.spans:
                        attrs = {}
                        for a in sp.attributes:
                            v = a.value
                            if v.HasField("string_value"): attrs[a.key] = v.string_value
                            elif v.HasField("int_value"): attrs[a.key] = v.int_value
                            elif v.HasField("double_value"): attrs[a.key] = v.double_value
                            elif v.HasField("bool_value"): attrs[a.key] = v.bool_value
                        infos.append((sp.trace_id.hex(), not sp.parent_span_id,
                                      sp.name, attrs, sp.span_id.hex(),
                                      sp.parent_span_id.hex() if sp.parent_span_id else "",
                                      int(sp.start_time_unix_nano),
                                      int(sp.end_time_unix_nano)))
            resp = ExportTraceServiceResponse().SerializeToString()
        record(infos)
        self._send(200, resp)

    def do_GET(self):
        if self.path == "/api/stats":
            with lock:
                now = time.time()
                recent_arrivals = [t for t in arrivals if now - t <= ARRIVAL_WINDOW]
                while arrivals and now - arrivals[0] > ARRIVAL_WINDOW:
                    arrivals.popleft()
                buckets = [0] * int(ARRIVAL_WINDOW)
                for t in recent_arrivals:
                    buckets[int(ARRIVAL_WINDOW) - 1 - int(now - t)] += 1
                complete = sum(1 for e in state["per_trace"].values()
                               if e["root"] and e["spans"] == EXPECTED_SPANS)
                s = {"traces": len(state["traces"]), "spans": state["spans"],
                     "rate_buckets": buckets,
                     "traces_last_10s": sum(buckets[-10:]),
                     "expected_spans": EXPECTED_SPANS,
                     "complete": complete,
                     "partial": len(state["traces"]) - complete,
                     "traces_per_min": len(recent_arrivals),
                     "operations": dict(state["operations"]),
                     "rules": dict(state["rules"]),
                     "checkout_types": dict(state["checkout_types"]),
                     "logs": {"total": log_state["total"], "by_sev": dict(log_state["sev"])},
                     "recent_logs": list(recent_logs)[-30:][::-1],
                     "recent_traces": [{"trace_id": tid, "spans": spans,
                                        "logs": trace_logs.get(tid, [])}
                                       for tid, spans in list(state["recent"].items())[::-1]]}
            return self._send(200, json.dumps(s).encode(), "application/json")
        self._send(200, PAGE.encode(), "text/html; charset=utf-8")


if __name__ == "__main__":
    print(f"spans in:   POST http://{HOST}:{PORT}/v1/traces", flush=True)
    print(f"dashboard:  http://{HOST}:{PORT}/", flush=True)
    ThreadingHTTPServer((HOST, PORT), Handler).serve_forever()
