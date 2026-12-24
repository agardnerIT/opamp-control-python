#!/usr/bin/env python3
"""sampler-control — a cutdown OpAMP server that controls the demo sampler.

One process, one page. Standard OpAMP over WebSocket at /agent: the demo app
connects as an agent, we offer it one remote config file (`sampler.rules.json`,
plain JSON), it applies and reports RemoteConfigStatus APPLIED, and it streams
kept/dropped counters back as a CustomMessage.

The page is a two-line story for the video: edit the rules, push them, and
watch the sampling funnel move — all without touching the demo process.

Run: python3 sampler-control.py   (HTTP+UI on :7777, WebSocket /agent)
"""
import asyncio
import hashlib
import json
import threading
import time
from datetime import datetime

from fastapi import FastAPI, WebSocket
from fastapi.responses import HTMLResponse
from opamp_link import DEFAULT_RULES
from proto import opamp_pb2

import uvicorn

HOST = "127.0.0.1"
PORT = int("7777")
STATS_CAPABILITY = "io.agardnerit.samplerdemo.stats"
CONFIG_FILE = "sampler.rules.json"

lock = threading.Lock()
desired_rules = {"checkout_big_min_usd": DEFAULT_RULES["checkout_big_min_usd"],
                 "pct": dict(DEFAULT_RULES["pct"]),
                 "logs": {"keep_all_on_kept_trace": DEFAULT_RULES["logs"]["keep_all_on_kept_trace"],
                          "pct": dict(DEFAULT_RULES["logs"]["pct"]),
                          "route_pct": dict(DEFAULT_RULES["logs"].get("route_pct", {}))}}   # what we want agents to run
SEVS = ["ERROR", "WARN", "INFO", "DEBUG"]
agents = {}   # instance_uid (hex) -> agent record
history = []  # [{t, kept, dropped}] cumulative counters as the agent reports them
pushes = []   # [{t, label}] every config push, so the chart can mark the moment


# --------------------------------------------------------------------------
# OpAMP building blocks
# --------------------------------------------------------------------------
def config_hash(rules: dict) -> bytes:
    """Spec-style hash: sha256 of the deterministic AgentConfigMap bytes."""
    cm = opamp_pb2.AgentConfigMap(config_map={CONFIG_FILE: opamp_pb2.AgentConfigObject(
        body=json.dumps(rules).encode(), content_type="application/json")})
    return hashlib.sha256(cm.SerializeToString(deterministic=True)).digest()


def remote_config_msg(instance_uid: bytes, rules: dict) -> opamp_pb2.ServerToAgent:
    cm = opamp_pb2.AgentConfigMap(config_map={CONFIG_FILE: opamp_pb2.AgentConfigObject(
        body=json.dumps(rules).encode(), content_type="application/json")})
    rc = opamp_pb2.AgentRemoteConfig(config=cm, config_hash=config_hash(rules))
    return opamp_pb2.ServerToAgent(instance_uid=instance_uid, remote_config=rc)


# --------------------------------------------------------------------------
# FastAPI app: /agent WebSocket for OpAMP, /api for the page
# --------------------------------------------------------------------------
app = FastAPI()


@app.websocket("/agent")
async def agent_socket(ws: WebSocket):
    await ws.accept()
    uid = None
    try:
        while True:
            message = await ws.receive()
            if message["type"] == "websocket.disconnect":
                break
            frame = message.get("bytes")
            if not frame:
                continue
            agent_msg = opamp_pb2.AgentToServer.FromString(frame)
            uid = agent_msg.instance_uid.hex()
            reply = opamp_pb2.ServerToAgent(instance_uid=agent_msg.instance_uid)

            with lock:
                rec = agents.setdefault(uid, {
                    "_ws": ws,
                    "first_seen": time.time(), "push_count": 0,
                    "stats": {"kept": 0, "dropped": 0, "kept_by_rule": {}}})
                rec["last_seen"] = time.time()
                if agent_msg.HasField("agent_description"):
                    names = [a.value.string_value for a in agent_msg.agent_description.identifying_attributes
                             if a.key == "service.name"]
                    rec["service_name"] = names[0] if names else uid
                rec["connected"] = True
                rec.setdefault("last_status", None)
                if agent_msg.HasField("remote_config_status") and agent_msg.remote_config_status.status != 0:
                    rec["last_status"] = opamp_pb2.RemoteConfigStatuses.Name(
                        agent_msg.remote_config_status.status).replace("RemoteConfigStatuses_", "")
                    rec["applied_hash"] = agent_msg.remote_config_status.last_remote_config_hash.hex()
                if agent_msg.HasField("effective_config") and \
                        agent_msg.effective_config.config_map.config_map.get(CONFIG_FILE):
                    rec["applied_rules"] = json.loads(
                        agent_msg.effective_config.config_map.config_map[CONFIG_FILE].body)
                # messages without a fresh status still stand on the agent's last report
                reported = rec.get("applied_hash", "")
                if agent_msg.HasField("custom_message") and agent_msg.custom_message.data:
                    rec["stats"] = json.loads(agent_msg.custom_message.data)
                    rec["stats_at"] = time.time()
                    history.append({"t": rec["stats_at"],
                                    "kept": rec["stats"].get("kept", 0),
                                    "dropped": rec["stats"].get("dropped", 0)})
                    if len(history) > 900:   # 30 min at one sample per 2s
                        del history[:len(history) - 900]

                # offer the config unless the agent already reported our exact hash
                ours = config_hash(desired_rules).hex()
                if reported != ours:
                    rec["offered"] = True
                    reply = remote_config_msg(agent_msg.instance_uid, desired_rules)

            if reply.ByteSize():
                await ws.send_bytes(reply.SerializeToString())
    except Exception as exc:
        print(f"agent socket closed: {exc.__class__.__name__}: {exc}")
    finally:
        with lock:
            if uid and uid in agents:
                agents[uid]["connected"] = False


async def push_to_agents():
    """Push the desired config to every connected agent immediately."""
    sent = 0
    with lock:
        snapshot = list(agents.keys())
    for uid in snapshot:
        with lock:
            ws = agents[uid].get("_ws")
        if ws is not None:
            try:
                await ws.send_bytes(remote_config_msg(bytes.fromhex(uid), desired_rules).SerializeToString())
                with lock:
                    agents[uid]["push_count"] += 1
                sent += 1
            except Exception:
                pass
    return sent


@app.get("/api/defaults")
async def defaults():
    return DEFAULT_RULES


def _push_label(prev: dict, new: dict) -> str:
    """Short on-chart note for what this push changed."""
    changed = [f"{k} {v}%" for k, v in new.get("pct", {}).items()
               if prev.get("pct", {}).get(k) != v]
    if new.get("checkout_big_min_usd") != prev.get("checkout_big_min_usd"):
        changed.append(f"big ≥ ${new['checkout_big_min_usd']}")
    prev_logs, new_logs = prev.get("logs") or {}, new.get("logs") or {}
    for sev in SEVS:
        if prev_logs.get("pct", {}).get(sev) != new_logs.get("pct", {}).get(sev):
            changed.append(f"{sev} {prev_logs.get('pct', {}).get(sev, 0)}→{new_logs.get('pct', {}).get(sev, 0)}%")
    if prev_logs.get("keep_all_on_kept_trace") != new_logs.get("keep_all_on_kept_trace"):
        changed.append("log trace-coupling " + ("on" if new_logs.get("keep_all_on_kept_trace") else "off"))
    prev_routes, new_routes = prev_logs.get("route_pct") or {}, new_logs.get("route_pct") or {}
    for route, table in new_routes.items():
        for sev, v in table.items():
            old = (prev_routes.get(route) or {}).get(sev, 0)
            if old != v:
                changed.append(f"{route} {sev} {old}→{v}%")
    return ", ".join(changed) or "pushed"


@app.post("/api/rules")
async def set_rules(rules: dict):
    pct = rules.get("pct", {})
    if not isinstance(pct, dict) or any(
            not isinstance(v, (int, float)) or not 0 <= v <= 100 for v in pct.values()):
        return {"ok": False, "error": "pct values must be numbers 0-100"}
    if "checkout_big_min_usd" in rules and \
            not isinstance(rules["checkout_big_min_usd"], (int, float)):
        return {"ok": False, "error": "checkout_big_min_usd must be a number"}
    if "logs" in rules:
        logs = rules["logs"] or {}
        log_pct = logs.get("pct", {})
        if not isinstance(log_pct, dict) or any(
                not isinstance(v, (int, float)) or not 0 <= v <= 100 for v in log_pct.values()):
            return {"ok": False, "error": "logs.pct values must be numbers 0-100"}
        if not isinstance(logs.get("keep_all_on_kept_trace", False), bool):
            return {"ok": False, "error": "logs.keep_all_on_kept_trace must be true/false"}
        route_pct = logs.get("route_pct") or {}
        if not isinstance(route_pct, dict) or any(
                not isinstance(table, dict) or any(
                    not isinstance(v, (int, float)) or not 0 <= v <= 100 for v in table.values())
                for table in route_pct.values()):
            return {"ok": False, "error": "logs.route_pct values must be numbers 0-100"}
        rules["logs"] = {"keep_all_on_kept_trace": bool(logs.get("keep_all_on_kept_trace", False)),
                         "pct": log_pct,
                         "route_pct": route_pct}
    with lock:
        global desired_rules
        prev = dict(desired_rules)
        desired_rules = {**desired_rules, **rules}
        snapshot = {"checkout_big_min_usd": desired_rules["checkout_big_min_usd"],
                    "pct": dict(desired_rules["pct"]),
                    "logs": {"keep_all_on_kept_trace": desired_rules["logs"]["keep_all_on_kept_trace"],
                             "pct": dict(desired_rules["logs"]["pct"]),
                             "route_pct": dict(desired_rules["logs"].get("route_pct", {}))}}
        pushes.append({"t": time.time(), "label": _push_label(prev, snapshot)})
        del pushes[:-50]
    sent = await push_to_agents()
    return {"ok": True, "rules": snapshot, "pushed_to": sent}


@app.get("/api/state")
async def state():
    with lock:
        out = []
        for uid, rec in agents.items():
            out.append({k: v for k, v in rec.items() if k not in {"_ws"}} | {"uid": uid})
        return {"agents": out, "desired_rules": dict(desired_rules),
                 "config_json": json.dumps(desired_rules, indent=2),
                 "hash": config_hash(desired_rules).hex(),
                 "history": list(history), "pushes": list(pushes)}


@app.get("/", response_class=HTMLResponse)
def page():
    return PAGE


PAGE = """<!doctype html><meta charset=utf-8><title>Sampler control</title>
<style>
 body{background:#0b0e13;color:#e8edf5;font-family:system-ui,sans-serif;margin:40px;display:flex;gap:48px}
 h1{font-size:20px;letter-spacing:.12em;text-transform:uppercase;color:#8ea3c0;position:fixed;top:0;left:0;right:0;
    margin:0;padding:14px 40px 10px;background:#0b0e13;border-bottom:1px solid #1b2434;z-index:10}
 .col{margin-top:56px}
 .panel{background:#11161f;border:1px solid #1b2434;border-radius:12px;padding:22px 26px;margin-bottom:22px}
 .panel h2{font-size:14px;letter-spacing:.12em;text-transform:uppercase;color:#8ea3c0;margin:0 0 14px}
 input,button{font:inherit}
 input{width:80px;background:#0b0e13;color:#e8edf5;border:1px solid #33415c;border-radius:8px;padding:8px 10px}
 label{display:block;color:#8ea3c0;font-size:16px;margin:10px 0}
 label b{color:#e8edf5;display:inline-block;min-width:225px}
 label.row{display:flex;align-items:center;gap:12px}
 label.row b{min-width:172px}
 label.row span{color:#8ea3c0}
 button{background:#1b6f43;color:#fff;border:1px solid #2ea364;border-radius:8px;
        padding:10px 20px;font-size:17px;cursor:pointer;margin-right:10px}
 button.ghost{background:#1b2434;color:#e8edf5;border-color:#33415c}
 pre{color:#9fb3d0;font-size:14px;white-space:pre-wrap}
 .dot{display:inline-block;width:11px;height:11px;border-radius:50%;background:#ff7b72;margin-right:8px}
 .dot.on{background:#3ddc84}
 .stat{font-size:56px;font-weight:800;font-variant-numeric:tabular-nums}
 table{border-collapse:collapse;font-size:19px}
 td,th{padding:4px 16px 4px 0;text-align:left}
 th{color:#8ea3c0;font-size:13px;letter-spacing:.1em;text-transform:uppercase}
 td.num{font-variant-numeric:tabular-nums;text-align:right}
 .muted{color:#8ea3c0;font-size:14px}
</style>
<h1>Sampler control &mdash; OpAMP</h1>
<div class="col">
 <div class="panel">
  <h2>Rules to push &mdash; % of each bucket to keep</h2>
  <label class=row><b>&ldquo;big&rdquo; checkout threshold</b><input id=big_min style=width:90px value=10000><span>$</span></label>
  <label class=row><b>checkout big orders</b><span>keep</span><input id=pct-checkout-big style=width:64px value=1><span>%</span></label>
  <label class=row><b>checkout small orders</b><span>keep</span><input id=pct-checkout-small style=width:64px value=1><span>%</span></label>
  <label class=row><b>checkout VIP customers</b><span>keep</span><input id=pct-checkout-vip style=width:64px value=1><span>%</span></label>
  <label class=row><b>searches</b><span>keep</span><input id=pct-search style=width:64px value=1><span>%</span></label>
  <label class=row><b>admin refunds</b><span>keep</span><input id=pct-admin-refund style=width:64px value=1><span>%</span></label>
  <label class=row><b>everything else</b><span>keep</span><input id=pct-default style=width:64px value=0><span>%</span></label>
  <div style=margin:18px 0 4px><h2 style="font-size:14px;letter-spacing:.12em;text-transform:uppercase;color:#8ea3c0;margin:0 0 10px">Log capture &mdash; % of each severity to keep</h2>
  <label class=row><b>ERROR logs</b><span>keep</span><input id=pct-log-ERROR style=width:64px value=100><span>%</span></label>
  <label class=row><b>WARN logs</b><span>keep</span><input id=pct-log-WARN style=width:64px value=100><span>%</span></label>
  <label class=row><b>INFO logs</b><span>keep</span><input id=pct-log-INFO style=width:64px value=1><span>%</span></label>
  <label class=row><b>DEBUG logs</b><span>keep</span><input id=pct-log-DEBUG style=width:64px value=0><span>%</span></label>
  <label class=row><b>incident dial &mdash; DEBUG on /checkout</b><span>route override, wins over the table</span><input id=pct-log-route-checkout-DEBUG style=width:64px value=0><span>%</span></label>
  <label class=row><b>every log on a kept trace</b><span>ignores the table &mdash; capture all depths on sampled traces (P1 depth)</span><input id=logs-keep-all type=checkbox style=width:20px></label></div>
  <button onclick=push()>Push over OpAMP</button>
  <button class=ghost onclick=reset()>Reset defaults</button>
  <p class=muted>Pushed config &mdash; what the demo agent receives as <code>sampler.rules.json</code>:</p>
  <pre id=config_preview></pre>
 </div>
</div>
<div class="col">
 <div class="panel"><h2>Agent</h2><div id=agent>waiting for the demo agent&hellip;</div></div>
 <div class="panel"><h2>Sampling since the demo started</h2>
   <canvas id=chart width=640 height=240 style="width:640px;height:240px;background:#0b0e13;border-radius:8px"></canvas>
   <div class=muted style=margin-top:6px>traces kept per 2s &mdash; white line = config pushed over OpAMP</div>
   <div class=stat id=kept style=margin-top:14px>&mdash;</div>
   <div class=muted>traces kept / dropped in the demo process</div>
   <table style=margin-top:16px><tr><th>rule</th><th class=num>kept</th></tr><tbody id=rules></tbody></table>
   <h2 style="font-size:14px;letter-spacing:.12em;text-transform:uppercase;color:#8ea3c0;margin:26px 0 8px">Logs kept / dropped by severity</h2>
   <table><tr><th>severity</th><th class=num>kept</th><th class=num>dropped</th></tr><tbody id=logstats></tbody></table>
   <h2 style="font-size:14px;letter-spacing:.12em;text-transform:uppercase;color:#8ea3c0;margin:26px 0 8px">Logs decided by the route dial</h2>
   <table><tr><th>route</th><th class=num>kept</th><th class=num>dropped</th></tr><tbody id=logroutes></tbody></table>
 </div>
</div>
<script>
const cv=document.getElementById('chart'), cx=cv.getContext('2d');
function drawChart(history, pushes){
 cx.clearRect(0,0,cv.width,cv.height);
 if(history.length<2){cx.fillStyle='#8ea3c0';cx.font='16px system-ui';
   cx.fillText('waiting for the demo agent…',20,40);return;}
 // kept per 2s interval, from cumulative counters
 const pts=history.map(h=>h.kept), base=pts[0];
 const per=pts.slice(1).map((v,i)=>({t:history[i+1].t,v:v-pts[i]}));
 const t0=history[0].t, t1=history[history.length-1].t;
 const w=cv.width-20,hh=cv.height-30;
 const max=Math.max(10,...per.map(p=>p.v))*1.25;   // headroom so the line never rides the top
 const x=t=>20+(t-t0)/(t1-t0||1)*(w-10), y=v=>hh-(v/max)*(hh-10)+8;
 // green kept area
 cx.beginPath();cx.moveTo(x(per[0].t),y(0));
 per.forEach(p=>cx.lineTo(x(p.t),y(p.v)));
 cx.lineTo(x(per[per.length-1].t),y(0));cx.closePath();
 cx.fillStyle='rgba(61,220,132,.25)';cx.fill();
 cx.beginPath();per.forEach((p,i)=>i?cx.lineTo(x(p.t),y(p.v)):cx.moveTo(x(p.t),y(p.v)));
 cx.strokeStyle='#3ddc84';cx.lineWidth=2;cx.stroke();
 // push markers
 cx.strokeStyle='#e8edf5';cx.setLineDash([4,4]);
 pushes.forEach(p=>{if(p.t>=t0){cx.beginPath();cx.moveTo(x(p.t),8);cx.lineTo(x(p.t),hh+8);cx.stroke();
   cx.fillStyle='#e8edf5';cx.font='12px system-ui';cx.save();
   cx.translate(x(p.t)+4,16);cx.fillText(p.label,0,0);cx.restore();}});
 cx.setLineDash([]);
 cx.fillStyle='#8ea3c0';cx.font='12px system-ui';
 cx.fillText('0',22,hh+20);cx.textAlign='right';
 cx.fillText(String(max),cv.width-4,y(max));cx.textAlign='left';
}

async function refresh(){
 const s=await (await fetch('/api/state')).json();
 drawChart(s.history||[], s.pushes||[]);
 if(!formSynced && s.desired_rules){fillForm(s.desired_rules); formSynced=true;}
 const a=s.agents[0];
 const logsCfg=a&&a.applied_rules&&a.applied_rules.logs||null;
 const logsStr=logsCfg?` &mdash; logs: `+
   Object.entries(logsCfg.pct||{}).map(([k,v])=>`${k} ${v}%`).join(', ')+
   ` (trace coupling ${logsCfg.keep_all_on_kept_trace?'on':'off'})`:'',
 routesStr=logsCfg&&logsCfg.route_pct&&Object.keys(logsCfg.route_pct).length
   ?' &mdash; route dial: '+Object.entries(logsCfg.route_pct)
      .map(([r2,t])=>r2+' '+Object.entries(t).map(([s,v])=>`${s} ${v}%`).join(', ')).join('; '):'';
 document.getElementById('agent').innerHTML = a
  ? `<span class="dot${a.connected?' on':''}"></span><b>${a.service_name||a.uid}</b>`+
    ` &mdash; config status: <b>${a.last_status||'waiting'}</b>`+
    (a.applied_rules?' &mdash; running: '+
     Object.entries(a.applied_rules.pct||{}).map(([k,v])=>`${k} ${v}%`).join(', ')+logsStr+routesStr:'')
  : 'no demo agent connected';
 const st=a&&a.stats||{};
 const k=st.kept||0,d=st.dropped||0;
 document.getElementById('kept').textContent = (k+d)?`${k} / ${d}  (${100*k/(k+d)|0}%)`:'—';
 document.getElementById('rules').innerHTML =
  Object.entries(st.kept_by_rule||{}).map(([r,n])=>`<tr><td>${r}</td><td class=num>${n}</td></tr>`).join('');
 const lg=st.logs||{};
 const rows=SEVS.map(sv=>`<tr><td>${sv}</td><td class=num>${(lg.kept_by_sev||{})[sv]||0}</td><td class=num>${(lg.dropped_by_sev||{})[sv]||0}</td></tr>`).join('');
 document.getElementById('logstats').innerHTML = rows || '<tr><td colspan=3 class=muted>no logs yet</td></tr>';
 const kr=lg.kept_by_route||{}, dr=lg.dropped_by_route||{};
 const routes=[...new Set([...Object.keys(kr),...Object.keys(dr)])];
 document.getElementById('logroutes').innerHTML =
  routes.map(rt=>`<tr><td>${rt}</td><td class=num>${kr[rt]||0}</td><td class=num>${dr[rt]||0}</td></tr>`).join('')
  || '<tr><td colspan=3 class=muted>no route-dial decisions yet</td></tr>';
 document.getElementById('config_preview').textContent=s.config_json;
}
const BUCKETS=['checkout-big','checkout-small','checkout-vip','search','admin-refund','default'];
const SEVS=['ERROR','WARN','INFO','DEBUG'];
function rulesFromForm(){
 const pct={};
 BUCKETS.forEach(k=>pct[k]=+document.getElementById('pct-'+k).value);
 const logPct={}; SEVS.forEach(s=>logPct[s]=+document.getElementById('pct-log-'+s).value);
 const routePct={}, incident=+document.getElementById('pct-log-route-checkout-DEBUG').value;
 if(incident>0) routePct['/checkout']={DEBUG:incident};
 return {checkout_big_min_usd:+document.getElementById('big_min').value, pct,
         logs:{keep_all_on_kept_trace:document.getElementById('logs-keep-all').checked, pct:logPct,
               route_pct:routePct}};
}
function fillForm(r){
 document.getElementById('big_min').value=r.checkout_big_min_usd;
 BUCKETS.forEach(k=>document.getElementById('pct-'+k).value=(r.pct?.[k]??0));
 if(r.logs){ SEVS.forEach(s=>document.getElementById('pct-log-'+s).value=(r.logs.pct?.[s]??0));
   document.getElementById('logs-keep-all').checked=!!r.logs.keep_all_on_kept_trace;
   document.getElementById('pct-log-route-checkout-DEBUG').value=(r.logs.route_pct?.['/checkout']?.DEBUG??0); }
}
async function push(){
 const r=rulesFromForm(); fillForm(r);
 const res=await (await fetch('/api/rules',{method:'POST',headers:{'Content-Type':'application/json'},
   body:JSON.stringify(r)})).json();
 if(!res.ok) alert(res.error);
}
async function reset(){
 const def=await (await fetch('/api/defaults')).json();
 fillForm(def); await push();
}
let formSynced=false;
refresh(); setInterval(refresh,1000);
</script>"""


if __name__ == "__main__":
    print(f"Sampler control: UI  http://{HOST}:{PORT}/   OpAMP ws://{HOST}:{PORT}/agent")
    uvicorn.run(app, host=HOST, port=PORT, log_level="warning")
