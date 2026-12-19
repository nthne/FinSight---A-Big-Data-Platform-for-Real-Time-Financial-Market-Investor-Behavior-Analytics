"""Live defense probe: real HTTP, Kafka, Bronze and MongoDB observations.

Run only in an isolated FinSight demo cluster. No offset commits, no DB writes
other than the normal ingestion path, no checkpoint resets. Pushgateway stores
the latest short-lived observation (not application telemetry).
"""
from __future__ import annotations

import argparse
import base64
import concurrent.futures
from datetime import datetime, timezone, timedelta
import json
import getpass
import os
from pathlib import Path
import subprocess
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid


NAMES = ("sent accepted rejected kafka_quotes kafka_invalid_market dlq "
         "bronze_rows spark_quotes mongo_verified api_verified duplicate_blocked "
         "invalid_blocked finished normal_http duplicate_http invalid_http "
         "spark_offsets_verified api_http api_reason").split()


def kubectl(*args, stdin=None, timeout=20):
    return subprocess.run(["kubectl", "-n", "finsight", *args], input=stdin,
                          text=True, encoding="utf-8", capture_output=True,
                          timeout=timeout, check=True).stdout.strip()


def remote(deployment, container, code, params, timeout=20):
    prefix = "import json\nP=json.loads(" + repr(json.dumps(params)) + ")\n"
    output = kubectl("exec", "-i", "deployment/" + deployment, "-c", container,
                     "--", "python", "-", stdin=prefix + code, timeout=timeout)
    return json.loads(output.splitlines()[-1])


KAFKA = """
import os, time, uuid
from confluent_kafka import Consumer, TopicPartition
c=Consumer({'bootstrap.servers':os.environ['KAFKA_BOOTSTRAP_SERVERS'],
            'group.id':'defense-read-'+str(uuid.uuid4()),
            'enable.auto.commit':False,'auto.offset.reset':'error'})
topics=['market-quotes','dead-letter-events']
try:
    if not P.get('starts'):
        offsets={}
        for t in topics:
            md=c.list_topics(t,timeout=5).topics[t]
            if md.error: raise RuntimeError(str(md.error))
            offsets[t]={str(p):c.get_watermark_offsets(TopicPartition(t,p),timeout=5)[1]
                        for p in md.partitions}
        print(json.dumps(offsets))
    else:
        starts=P['starts']
        matches={'kafka_quotes':0,'kafka_invalid_market':0,'dlq':0,'required_offsets':{}}
        ends={}
        assignments=[]
        for t,parts in starts.items():
            for p,start in parts.items():
                p=int(p)
                low,high=c.get_watermark_offsets(TopicPartition(t,p),timeout=5)
                if low>start or high<start or high-start>10000:
                    raise RuntimeError('Offset range unavailable or too large')
                if high>start:
                    ends[t,p]=high
                    assignments.append(TopicPartition(t,p,start))
        if assignments: c.assign(assignments)
        deadline=time.monotonic()+8
        while ends and time.monotonic()<deadline:
            m=c.poll(0.5)
            if m is None: continue
            if m.error(): raise RuntimeError(str(m.error()))
            k=(m.topic(),m.partition())
            if k not in ends: continue
            if m.offset()<ends[k]:
                d=json.loads(m.value())
                if m.topic()=='market-quotes':
                    if d.get('event_id')==P['event_id']:
                        matches['kafka_quotes']+=1
                        part=str(m.partition())
                        offsets=matches['required_offsets']
                        offsets[part]=max(offsets.get(part,0),m.offset()+1)
                    elif d.get('payload',{}).get('quote_id')==P['quote_id']:
                        matches['kafka_invalid_market']+=1
                else:
                    raw=d.get('raw_record',{})
                    if raw.get('payload',{}).get('quote_id')==P['quote_id'] and not raw.get('event_id'):
                        matches['dlq']+=1
            if m.offset()>=ends[k]-1:
                del ends[k]
                c.pause([TopicPartition(*k)])
        if ends: raise RuntimeError('Kafka scan did not reach snapshot end')
        print(json.dumps(matches))
finally:
    c.close()
"""

MONGO = """
import os
from datetime import datetime
from pymongo import MongoClient
client=MongoClient(os.environ['MONGO_URI'],serverSelectionTimeoutMS=4000)
db=client[os.environ.get('MONGO_DATABASE','finsight')]
# Read completed query progress before reading its sink.
progress=db.pipeline_quality_metrics.find_one(
    {'kind':'progress','query_name':'market_1m'},sort=[('timestamp',-1)])
ends=[]
for src in (progress or {}).get('sources',[]):
    try:
        value=src.get('end_offset')
        for _ in range(2):
            if isinstance(value,str): value=json.loads(value)
        if isinstance(value,dict): ends.append(value)
    except (ValueError,TypeError): pass
start=datetime.fromisoformat(P['window'])
doc=db.asset_time_series_summary.find_one({'asset_symbol':P['symbol'],
    'granularity':'1m','layer':'speed','window_start':start})
if doc is None: print('null')
else:
    print(json.dumps({'quote_count':doc.get('quote_count'),'close':doc.get('close'),
      'source':doc.get('source'),'end_offsets':ends,'last_event_time':doc.get('last_event_time').isoformat()
      if doc.get('last_event_time') else None}))
client.close()
"""

BRONZE = """
import os
import pyarrow.dataset as ds
import pyarrow.fs as fs
from urllib.parse import urlsplit
endpoint=urlsplit(os.environ['MINIO_ENDPOINT'])
filesystem=fs.S3FileSystem(access_key=os.environ['AWS_ACCESS_KEY_ID'],
    secret_key=os.environ['AWS_SECRET_ACCESS_KEY'],endpoint_override=endpoint.netloc,
    scheme=endpoint.scheme,region=os.environ.get('AWS_REGION','us-east-1'))
path=os.environ.get('MINIO_BUCKET','fin-sight')+'/bronze/event_type=market_quote/event_date='+P['date']
if filesystem.get_file_info(path).type==fs.FileType.NotFound: print('0')
else:
    dataset=ds.dataset(path,filesystem=filesystem,format='parquet')
    print(json.dumps(dataset.count_rows(filter=ds.field('event_id')==P['event_id'])))
"""


def http(url, data=None, headers=None, method=None, timeout=12):
    req=urllib.request.Request(url,data=data,headers=headers or {},method=method)
    try:
        with urllib.request.urlopen(req,timeout=timeout) as response:
            return response.status,response.read().decode()
    except urllib.error.HTTPError as error:
        return error.code,error.read().decode()


def same_quote(doc, event):
    if not doc or doc.get("source")!=event["source"] or doc.get("close")!=event["payload"]["close_price"]:
        return False
    try:
        actual=datetime.fromisoformat(doc["last_event_time"].replace("Z","+00:00"))
        if actual.tzinfo is None: actual=actual.replace(tzinfo=timezone.utc)
        return actual==datetime.fromisoformat(event["event_time"])
    except (KeyError,TypeError,ValueError):
        return False


BATCH_CHECK = """
import os
from datetime import datetime, timezone
from pymongo import MongoClient
client=MongoClient(os.environ['MONGO_URI'],serverSelectionTimeoutMS=4000)
db=client[os.environ.get('MONGO_DATABASE','finsight')]
metrics=db.pipeline_quality_metrics
if P.get('restore'):
    import pyarrow.fs as fs
    from urllib.parse import urlsplit
    run='k8s-full-20261213'
    if not metrics.find_one({'kind':'batch_publish','query_name':'gold_to_mongo','run_id':run}):
        raise RuntimeError('No successful matching Gold publication; refusing restore')
    endpoint=urlsplit(os.environ['MINIO_ENDPOINT'])
    filesystem=fs.S3FileSystem(access_key=os.environ['AWS_ACCESS_KEY_ID'],
        secret_key=os.environ['AWS_SECRET_ACCESS_KEY'],endpoint_override=endpoint.netloc,
        scheme=endpoint.scheme,region=os.environ.get('AWS_REGION','us-east-1'))
    path='fin-sight/audits/'+run+'/_runs/'+run
    records=[]
    for f in filesystem.get_file_info(fs.FileSelector(path)):
        if f.type==fs.FileType.File and f.base_name.startswith('part-'):
            with filesystem.open_input_file(f.path) as stream:
                records.extend(json.loads(line) for line in stream.read().decode('utf-8').splitlines() if line.strip())
    if len(records)!=1 or records[0].get('run_id')!=run:
        raise RuntimeError('Missing exact original metadata')
    m=records[0]
    keys=('input_rows','silver_rows','rejected_rows','price_outlier_rows')
    if not m.get('serving') or not m['serving'].get('cutoffs'):
        raise RuntimeError('No serving cutoff evidence')
    if any(type(m.get(k)) is not int or m[k]<0 for k in keys) or m['input_rows']!=m['silver_rows']+m['rejected_rows']:
        raise RuntimeError('Original counters invalid')
    completed=datetime.fromisoformat(m['completed_at'].replace('Z','+00:00'))
    duration=float(m['duration_seconds'])
    if completed.tzinfo is None or not 0<=duration<float('inf'):
        raise RuntimeError('Invalid original timing')
    metrics.update_one({'_id':'batch_run|market_batch|'+run+'|0'},
        {'$setOnInsert':{'kind':'batch_run','query_name':'market_batch','run_id':run,'batch_id':0,
          'completed_at':completed,'computed_at':datetime.now(timezone.utc),'duration_seconds':duration,
          'restored_from':path,**{k:m[k] for k in keys}}},upsert=True)
fields={'run_id':1,'completed_at':1,'duration_seconds':1,'input_rows':1,'silver_rows':1,'rejected_rows':1}
print(json.dumps({'database':db.name,
    'batch_run':metrics.find_one({'kind':'batch_run'},fields,sort=[('completed_at',-1)]),
    'batch_publish':metrics.find_one({'kind':'batch_publish'},{'run_id':1,'query_name':1}),
    'market_cutoff':db.lambda_state.find_one({'_id':'market:1m'},{'batch_cutoff':1,'run_id':1})},default=str))
client.close()
"""


def offsets_cover(doc, required):
    if not doc or not required:
        return False
    for source in doc.get("end_offsets", []):
        offsets=source.get("market-quotes", {})
        if isinstance(offsets,dict) and all(
            part in offsets and int(offsets[part])>=end for part,end in required.items()):
            return True
    return False


def token_value(prompt=False):
    token=os.environ.get("FINSIGHT_DEMO_ANALYTICS_TOKEN","").strip()
    if prompt:
        entered=getpass.getpass("Supabase access token (hidden; Enter to use environment): ").strip()
        token=entered or token
    if token.lower().startswith("bearer "):
        token=token[7:].strip()
    return token


def api_check(args, token, event=None, window=None):
    """Return verified, HTTP status, reason. Never print auth headers/body."""
    params={"symbol":args.symbol.upper(),"granularity":"1m","limit":5}
    if window is not None:
        params.update({"from":window.isoformat(),"to":(window+timedelta(minutes=1)).isoformat()})
    try:
        status,body=http(args.app.rstrip("/")+"/api/analytics/market/series?"+urllib.parse.urlencode(params),
                         headers={"Authorization":"Bearer "+token},timeout=8)
        if status in (401,403): return 0,status,2
        if status!=200: return 0,status,3
        response=json.loads(body)
        points=response["data"]["points"]
        if not isinstance(points,list): return 0,status,5
        if event is None:
            print("Authenticated API returned",len(points),"points; authentication check only.",flush=True)
            return 1,status,1
        for p in points:
            ts=datetime.fromisoformat(p["window_start"].replace("Z","+00:00"))
            if ts==window and p.get("layer")=="speed" and p.get("quote_count")==1 and p.get("close")==event["payload"]["close_price"]:
                return 1,status,1
        cutoff=response.get("meta",{}).get("source",{}).get("batch_cutoff")
        print("API 200 but no matching speed result; points:",len(points),"cutoff:",cutoff,
              "layers:",[p.get("layer") for p in points],flush=True)
        return 0,status,4
    except (OSError,ValueError,KeyError,TypeError,AttributeError) as error:
        print("API check failed:",type(error).__name__,flush=True)
        return 0,-1,5


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--confirm-isolated",action="store_true",
                        help="Required: demo-only cluster; collector paused and no competing quotes")
    parser.add_argument("--gateway",default="http://127.0.0.1:8080")
    parser.add_argument("--pushgateway",default="http://127.0.0.1:9091")
    parser.add_argument("--app",default="http://127.0.0.1:3000")
    parser.add_argument("--symbol",default="AAPL")
    parser.add_argument("--timeout",type=int,default=70)
    parser.add_argument("--verify-api",action="store_true",help="Prompt for access token securely")
    parser.add_argument("--check-api",action="store_true",help="Read-only authentication preflight; no event injection")
    parser.add_argument("--check-batch",action="store_true",help="Read-only batch metadata diagnostic")
    parser.add_argument("--restore-audit-batch-metrics",action="store_true",help="Restore verified original audit monitoring metadata")
    args=parser.parse_args()
    if args.check_batch or args.restore_audit_batch_metrics:
        if args.check_batch and args.restore_audit_batch_metrics: parser.error("Select one batch operation")
        try:
            result=remote("finsight-speed-layer","speed-layer",BATCH_CHECK,
                          {"restore":args.restore_audit_batch_metrics},timeout=45)
        except subprocess.CalledProcessError as error:
            print("Batch diagnostic failed:",error.stderr[-1500:])
            return 1
        print(json.dumps(result,indent=2))
        return 0
    api_token=token_value(args.verify_api or args.check_api)
    if args.check_api:
        if not api_token: parser.error("Access token required")
        ok,status,reason=api_check(args,api_token)
        print("API preflight:",status,"reason:",reason)
        return 0 if ok else 1
    if args.verify_api and not api_token: parser.error("Access token required")
    if not args.confirm_isolated: parser.error("Use an isolated cluster and pass --confirm-isolated")
    if args.timeout<10 or args.timeout>120: parser.error("--timeout must be 10..120")
    root=Path(__file__).resolve().parents[2]
    event=json.loads((root/"data-contracts/fixtures/valid-market-quote.json").read_text())
    event["asset_symbol"]=args.symbol.upper()
    event["payload"]["provider_symbol"]=event["asset_symbol"]
    event["event_id"]=str(uuid.uuid4())
    event["payload"]["quote_id"]=str(uuid.uuid4())
    event["source"]="defense-demo-"+uuid.uuid4().hex[:10]
    values=dict.fromkeys(NAMES,-1)
    values.update(sent=0,accepted=0,rejected=0,finished=0,
                  api_verified=-1 if api_token else -2,api_reason=6 if api_token else 0)
    started=time.time()

    def publish():
        lines=["finsight_demo_started_timestamp "+str(started)]
        lines += ["finsight_demo_"+k+" "+str(v) for k,v in values.items()]
        body=("\n".join(lines)+"\n").encode()
        status,_=http(args.pushgateway.rstrip("/")+"/metrics/job/finsight-defense-demo",
                      body,{"Content-Type":"text/plain; version=0.0.4"},"PUT",5)
        if not 200<=status<300: raise RuntimeError("Pushgateway HTTP "+str(status))
        print(json.dumps(values,sort_keys=True),flush=True)

    publish()
    token=base64.b64decode(kubectl("get","secret","finsight-platform-secrets",
            "-o","jsonpath={.data.gateway-token}")).decode()
    starts=remote("finsight-ingestion","gateway",KAFKA,{})
    now=datetime.now(timezone.utc)
    now=now.replace(microsecond=now.microsecond//1000*1000)
    window=now.replace(second=0,microsecond=0)
    event["event_time"]=event["ingestion_time"]=now.isoformat()
    params={"window":window.isoformat(),"symbol":event["asset_symbol"],
            "date":now.date().isoformat(),"event_id":event["event_id"],
            "quote_id":event["payload"]["quote_id"],"starts":starts}
    if remote("finsight-speed-layer","speed-layer",MONGO,params) is not None:
        raise RuntimeError("Current minute already has a speed aggregate; pause collector and retry in an empty minute")
    print("Trace event_id:",event["event_id"],"quote_id:",event["payload"]["quote_id"],"source:",event["source"],"window:",params["window"],flush=True)
    invalid=json.loads(json.dumps(event))
    del invalid["event_id"]
    for key,payload in zip(("normal_http","duplicate_http","invalid_http"),(event,event,invalid)):
        values["sent"]+=1
        status,body=http(args.gateway.rstrip("/")+"/v1/events",json.dumps(payload).encode(),
                         {"Content-Type":"application/json","x-ingestion-token":token},"POST")
        values[key]=status
        print(key,"Gateway HTTP",status,body[:300],flush=True)
        if status==202 and json.loads(body).get("event_id")==event["event_id"]:
            values["accepted"]+=1
        if status==422 and "SCHEMA_VALIDATION_ERROR" in body: values["rejected"]+=1
        publish()

    deadline=time.monotonic()+args.timeout
    required_offsets={}
    tasks={
        "kafka":("finsight-ingestion","gateway",KAFKA),
        "mongo":("finsight-speed-layer","speed-layer",MONGO),
        "bronze":("finsight-speed-layer","speed-layer",BRONZE),
    }
    with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
        while time.monotonic()<deadline:
            futures={pool.submit(remote,*v,params,15):k for k,v in tasks.items()}
            current_mongo=None
            for future in concurrent.futures.as_completed(futures):
                kind=futures[future]
                try: result=future.result()
                except Exception as error:
                    print(kind,"not verified:",type(error).__name__,flush=True)
                    continue
                if kind=="kafka":
                    required_offsets=result.pop("required_offsets")
                    values.update(result)
                    if result["kafka_quotes"]>=2 and result["dlq"]>=1:
                        values["invalid_blocked"]=int(values["rejected"]==1 and
                            result["kafka_invalid_market"]==0 and result["dlq"]==1)
                elif kind=="bronze":
                    values["bronze_rows"]=result
                elif same_quote(result,event):
                    current_mongo=result
                    values["spark_quotes"]=result["quote_count"]
                    values["mongo_verified"]=1
                publish()
            if current_mongo is not None and values["kafka_quotes"]==2:
                covered=offsets_cover(current_mongo,required_offsets)
                values["spark_offsets_verified"]=int(covered)
                if covered:
                    values["duplicate_blocked"]=int(current_mongo["quote_count"]==1)
            if api_token and values["mongo_verified"]==1:
                verified,status,reason=api_check(args,api_token,event,window)
                values.update(api_verified=verified,api_http=status,api_reason=reason)
                print("Analytics API:",status,"reason:",reason,flush=True)
            publish()
            if (values["duplicate_blocked"]==1 and values["invalid_blocked"]==1
                and values["bronze_rows"]>=1 and (not api_token or values["api_verified"]==1)):
                break
            time.sleep(2)
    values["finished"]=1
    publish()
    print("Pending = not verified. Finished does not mean passed.",flush=True)
    return 0 if (values["sent"]==3 and values["accepted"]==2 and values["rejected"]==1
                 and values["duplicate_blocked"]==values["invalid_blocked"]==1
                 and values["bronze_rows"]>=1 and (not api_token or values["api_verified"]==1)) else 1


if __name__=="__main__":
    raise SystemExit(main())
