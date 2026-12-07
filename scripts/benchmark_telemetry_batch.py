#!/usr/bin/env python3
"""Bounded telemetry benchmark. Cloud writes require a second explicit project-ref confirmation.

The script can load the operator's existing ignored .env.cloud.local and gateway config; it
never prints token/DSN/env values. Synthetic writes are retained (no automatic cleanup).
"""
from __future__ import annotations
import argparse, concurrent.futures, json, os, statistics, subprocess, sys, time, uuid
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit
import httpx

ROOT=Path(__file__).resolve().parents[1]
EXPECTED_PROJECT_REF="dycumykhciwzplyiqftz"
sys.path.insert(0,str(ROOT))
from backend.scripts.local_env import load_cloud_local_env


def pct(values, p):
    if not values:return 0.0
    ordered=sorted(values);return round(ordered[min(len(ordered)-1,int((len(ordered)-1)*p))],2)


def main() -> int:
    load_cloud_local_env(ROOT)
    parser=argparse.ArgumentParser(description="Send a capped controlled HTTP batch load and report per-message ACK outcomes")
    parser.add_argument("--url",default="http://127.0.0.1:8000",help="Existing API base URL; no embedded credentials/query string")
    parser.add_argument("--jsonl",help="Validated JSONL input; mutually exclusive with generated sample load")
    parser.add_argument("--count",type=int,default=0,help="Generate this many synthetic records (1..10000)")
    parser.add_argument("--duration-seconds",type=float,help="Paced synthetic run; maximum 600 seconds")
    parser.add_argument("--sample-interval-seconds",type=float,default=2,help="Paced collection interval; default matches normal 2s polls")
    parser.add_argument("--config",help="Existing gateway JSON; defaults to GATEWAY_CONFIG or gateway/config.phase22-cloud.json")
    parser.add_argument("--batch-size",type=int,default=50)
    parser.add_argument("--concurrency",type=int,default=2)
    parser.add_argument("--timeout",type=float,default=30)
    parser.add_argument("--write",action="store_true",help="Required opt-in: requests write telemetry records")
    parser.add_argument("--confirm-cloud-project-ref",help="Required for cloud mode; must exactly match the existing project ref")
    parser.add_argument("--ids-output",help="Optional file for generated/loaded message IDs, to verify accepted ID sets")
    args=parser.parse_args()
    if not args.write: parser.error("No request sent. Add --write after reviewing the exact target and data scope.")
    parsed=urlsplit(args.url)
    if parsed.scheme not in {"http","https"} or not parsed.hostname or parsed.username or parsed.password or parsed.query or parsed.fragment:
        parser.error("URL must be an http(s) base URL without credentials, query strings or fragments")
    remote=parsed.hostname not in {"localhost","127.0.0.1","::1"}
    cloud_mode=remote or os.getenv("ERPSON_CLOUD_TEST_ENABLE")=="1"
    if cloud_mode:
        if args.confirm_cloud_project_ref!=EXPECTED_PROJECT_REF or os.getenv("ERPSON_SUPABASE_PROJECT_REF")!=EXPECTED_PROJECT_REF:
            parser.error("Cloud write blocked: pass --confirm-cloud-project-ref and verify the existing local project ref")
        preflight=subprocess.run([sys.executable,str(ROOT/"backend/scripts/cloud_preflight.py")],cwd=ROOT,env=os.environ.copy(),
            capture_output=True,text=True,check=False)
        if preflight.returncode:parser.error("Read-only exact-project/TLS preflight failed; no benchmark requests were sent")
    token=os.getenv("GATEWAY_TOKEN")
    if not token:parser.error("GATEWAY_TOKEN is not configured in the local environment")
    batch_size=max(1,min(500,args.batch_size));concurrency=max(1,min(8,args.concurrency))
    config_path=Path(args.config or os.getenv("GATEWAY_CONFIG","gateway/config.phase22-cloud.json"))
    if not config_path.is_absolute():config_path=ROOT/config_path
    config=None
    if not args.jsonl:
        if not config_path.is_file():parser.error("The configured local gateway JSON file is missing; no records generated")
        try:config=json.loads(config_path.read_text(encoding="utf-8"))
        except Exception:parser.error("Gateway config JSON is invalid; no records generated")
    if args.jsonl and (args.count or args.duration_seconds is not None):parser.error("Choose --jsonl, --count, or --duration-seconds")
    if not args.jsonl and args.duration_seconds is None and not 1<=args.count<=10000:parser.error("--count must be in the range 1..10000")
    if args.duration_seconds is not None and not (0<args.duration_seconds<=600):parser.error("--duration-seconds must be in the range (0,600]")
    if not .2<=args.sample_interval_seconds<=60:parser.error("--sample-interval-seconds must be between 0.2 and 60")
    if args.timeout<=0 or args.timeout>180:parser.error("--timeout must be between 0 and 180 seconds")
    if config:
        for required in ("tenant_id","factory_id","gateway_id","machines"):
            if required not in config:parser.error(f"Gateway config missing {required}")
        machine_ids=[m.get("machine_id") for m in config["machines"] if m.get("machine_id")]
        if not machine_ids:parser.error("Gateway config has no machine_id entries")
    else:machine_ids=[]
    run_id=uuid.uuid4().hex[:12]
    messages=[]
    if args.jsonl:
        try:
            with open(args.jsonl,encoding="utf-8") as source:
                messages=[json.loads(line) for line in source if line.strip()]
        except Exception:parser.error("Could not load JSONL; no requests sent")
        if not 1<=len(messages)<=10000:parser.error("JSONL must contain 1..10000 messages")
    elif args.duration_seconds is None:
        messages=_generate(config,machine_ids,args.count,run_id)
    else:
        total_ticks=int(args.duration_seconds/args.sample_interval_seconds)+1
        if total_ticks*len(machine_ids)>10000:parser.error("Generated run exceeds 10000 message safety cap")

    stats={"http_200":0,"http_errors":0,"accepted":0,"inserted":0,"duplicate":0,"rejected":0,"retry":0,
        "sql_statements":[],"executemany_calls":[],"db_execute_ms":[],"db_transaction_ms":[],"server_persistence_ms":[],
        "batch_ms":[],"source_to_ack_ms":[],"artificial_db_delay_ms":[],"outcomes":[]}
    headers={"X-Gateway-Token":token};started=time.perf_counter()
    def post_batch(batch):
        begin=time.perf_counter()
        response=httpx.post(args.url.rstrip("/")+"/api/telemetry/ingest/batch",json={"messages":batch},
            headers=headers,timeout=args.timeout)
        took=(time.perf_counter()-begin)*1000
        if response.status_code>=400:return {"http_status":response.status_code,"http_ms":took,"outcomes":[]}
        body=response.json();return {"http_status":response.status_code,"http_ms":took,"body":body,"outcomes":body.get("results",[])}
    def consume(result,batch):
        stats["batch_ms"].append(result["http_ms"])
        if result["http_status"]!=200:stats["http_errors"]+=1;return
        stats["http_200"]+=1;body=result.get("body",{});performance=body.get("performance",{})
        if performance.get("artificial_db_statement_delay_ms") is not None:stats["artificial_db_delay_ms"].append(float(performance["artificial_db_statement_delay_ms"]))
        for key,target in (("sql_statements","sql_statements"),("executemany_calls","executemany_calls"),
            ("db_execute_ms","db_execute_ms"),("db_transaction_ms","db_transaction_ms"),("persistence_ms","server_persistence_ms")):
            if performance.get(key) is not None:stats[target].append(float(performance[key]))
        by_id={str(x.get("message_id")):x for x in result["outcomes"]}
        acked_at=datetime.now(timezone.utc)
        for message in batch:
            outcome=by_id.get(str(message.get("message_id")),{})
            status=outcome.get("status","missing_ack")
            stats["outcomes"].append(status)
            if outcome.get("accepted"):
                stats["accepted"]+=1
                stats["duplicate" if outcome.get("duplicate") else "inserted"]+=1
                try:
                    stamp=datetime.fromisoformat(str(message["timestamp"]).replace("Z","+00:00"))
                    stats["source_to_ack_ms"].append(max(0,(acked_at-stamp).total_seconds()*1000))
                except (KeyError,TypeError,ValueError):pass
            elif status=="retry":stats["retry"]+=1
            else:stats["rejected"]+=1
    with httpx.Client(timeout=args.timeout,limits=httpx.Limits(max_connections=concurrency+1,max_keepalive_connections=concurrency+1)) as client:
        # Patch requests through the reusable client in worker calls.
        def pooled_post(batch):
            begin=time.perf_counter()
            response=client.post(args.url.rstrip("/")+"/api/telemetry/ingest/batch",json={"messages":batch},headers=headers)
            took=(time.perf_counter()-begin)*1000
            if response.status_code>=400:return {"http_status":response.status_code,"http_ms":took,"outcomes":[]}
            body=response.json();return {"http_status":response.status_code,"http_ms":took,"body":body,"outcomes":body.get("results",[])}
        batches=[]
        if args.duration_seconds is not None:
            deadline=time.monotonic()+args.duration_seconds;next_tick=time.monotonic();tick=0
            with concurrent.futures.ThreadPoolExecutor(max_workers=concurrency) as pool:
                pending=[]
                while next_tick<=deadline:
                    now=datetime.now(timezone.utc)
                    sample=_generate(config,machine_ids,len(machine_ids),run_id,sequence=tick,stamp=now)
                    for start in range(0,len(sample),batch_size):
                        chunk=sample[start:start+batch_size]
                        if len(pending)>=concurrency*2:
                            done,pending_set=concurrent.futures.wait(pending,return_when=concurrent.futures.FIRST_COMPLETED)
                            for future in done:consume(future.result(),future._erp_batch)
                            pending=list(pending_set)
                        future=pool.submit(pooled_post,chunk);future._erp_batch=chunk;pending.append(future);messages.extend(chunk)
                    tick+=1;next_tick+=args.sample_interval_seconds
                    if next_tick>time.monotonic():time.sleep(next_tick-time.monotonic())
                for future in concurrent.futures.as_completed(pending):consume(future.result(),future._erp_batch)
        else:
            if not messages:messages=[]
            batches=[messages[i:i+batch_size] for i in range(0,len(messages),batch_size)]
            with concurrent.futures.ThreadPoolExecutor(max_workers=concurrency) as pool:
                futures=[]
                for batch in batches:
                    future=pool.submit(pooled_post,batch);future._erp_batch=batch;futures.append(future)
                for future in concurrent.futures.as_completed(futures):consume(future.result(),future._erp_batch)
    elapsed=time.perf_counter()-started
    if args.ids_output:
        Path(args.ids_output).write_text("\n".join(str(m.get("message_id")) for m in messages)+"\n",encoding="utf-8")
    result={"run_id":run_id,"target_host":parsed.hostname,"cloud_write":cloud_mode,
        "artificial_db_statement_delay_ms":max(stats["artificial_db_delay_ms"],default=0),"generated_or_loaded":len(messages),
        "http_200_batches":stats["http_200"],"http_error_batches":stats["http_errors"],"accepted":stats["accepted"],
        "inserted":stats["inserted"],"duplicates":stats["duplicate"],"rejected":stats["rejected"],"retry":stats["retry"],
        "elapsed_seconds":round(elapsed,3),"acked_messages_per_second":round(stats["accepted"]/elapsed,3) if elapsed else 0,
        "batch_latency_ms":{"p50":pct(stats["batch_ms"],.5),"p95":pct(stats["batch_ms"],.95)},
        "source_to_ack_ms":{"p50":pct(stats["source_to_ack_ms"],.5),"p95":pct(stats["source_to_ack_ms"],.95)},
        "sql_statements_per_batch":{"median":pct(stats["sql_statements"],.5),"max":max(stats["sql_statements"],default=0)},
        "executemany_calls_per_batch":{"median":pct(stats["executemany_calls"],.5)},
        "db_execute_ms":{"p50":pct(stats["db_execute_ms"],.5),"p95":pct(stats["db_execute_ms"],.95)},
        "db_transaction_ms":{"p50":pct(stats["db_transaction_ms"],.5),"p95":pct(stats["db_transaction_ms"],.95)},
        "server_persistence_ms":{"p50":pct(stats["server_persistence_ms"],.5),"p95":pct(stats["server_persistence_ms"],.95)}}
    print(json.dumps(result,indent=2))
    return 0 if stats["http_errors"]==0 and stats["retry"]==0 and stats["rejected"]==0 else 1


def _generate(config,machine_ids,count,run_id,sequence=0,stamp=None):
    messages=[];stamp=stamp or datetime.now(timezone.utc)
    for i in range(count):
        machine_id=machine_ids[(sequence*count+i)%len(machine_ids)]
        message_time=stamp
        messages.append({"schema_version":1,"message_id":str(uuid.uuid4()),"tenant_id":config["tenant_id"],
            "factory_id":config["factory_id"],"gateway_id":config["gateway_id"],"machine_id":machine_id,
            "timestamp":message_time.isoformat(),"gateway_received_at":datetime.now(timezone.utc).isoformat(),
            "source":"simulation","quality":"GOOD","values":{"temperature_actual":700+(sequence+i)%40,
            "temperature_target":750,"alarm_active":False,"benchmark_run_id":run_id}})
    return messages

if __name__=="__main__":raise SystemExit(main())
