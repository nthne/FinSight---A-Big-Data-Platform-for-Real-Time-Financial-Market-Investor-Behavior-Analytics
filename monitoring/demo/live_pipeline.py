"""Live defense probe: real HTTP, Kafka, Bronze and MongoDB observations.

Run only in an isolated FinSight demo cluster. No offset commits, no DB writes
other than the normal ingestion path, no checkpoint resets. Pushgateway stores
the latest short-lived observation (not application telemetry).
"""
from __future__ import annotations

import argparse
import base64
import concurrent.futures
from datetime import datetime, timezone
import json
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
         "invalid_blocked finished").split()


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
        matches={'kafka_quotes':0,'kafka_invalid_market':0,'dlq':0}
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
                    if d.get('event_id')==P['event_id']: matches['kafka_quotes']+=1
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
start=datetime.fromisoformat(P['window'])
doc=db.asset_time_series_summary.find_one({'asset_symbol':P['symbol'],
    'granularity':'1m','layer':'speed','window_start':start})
if doc is None: print('null')
else:
    print(json.dumps({'quote_count':doc.get('quote_count'),'close':doc.get('close'),
      'source':doc.get('source'),'last_event_time':doc.get('last_event_time').isoformat()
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


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--confirm-isolated",action="store_true",
                        help="Required: demo-only cluster; collector paused and no competing quotes")
    parser.add_argument("--gateway",default="http://127.0.0.1:8080")
    parser.add_argument("--pushgateway",default="http://127.0.0.1:9091")
    parser.add_argument("--app",default="http://127.0.0.1:3000")
    parser.add_argument("--symbol",default="AAPL")
    parser.add_argument("--timeout",type=int,default=70)
    args=parser.parse_args()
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
    values.update(sent=0,accepted=0,rejected=0,finished=0)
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
    print("Trace event_id:",event["event_id"],"source:",event["source"],"window:",params["window"],flush=True)
    invalid=json.loads(json.dumps(event))
    del invalid["event_id"]
    for payload in (event,event,invalid):
        values["sent"]+=1
        status,body=http(args.gateway.rstrip("/")+"/v1/events",json.dumps(payload).encode(),
                         {"Content-Type":"application/json","x-ingestion-token":token},"POST")
        print("Gateway HTTP",status,body[:300],flush=True)
        if status==202 and json.loads(body).get("event_id")==event["event_id"]:
            values["accepted"]+=1
        if status==422 and "SCHEMA_VALIDATION_ERROR" in body: values["rejected"]+=1
        publish()

    deadline=time.monotonic()+args.timeout
    api_token=os.environ.get("FINSIGHT_DEMO_ANALYTICS_TOKEN")
    tasks={
        "kafka":("finsight-ingestion","gateway",KAFKA),
        "mongo":("finsight-speed-layer","speed-layer",MONGO),
        "bronze":("finsight-speed-layer","speed-layer",BRONZE),
    }
    with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
        while time.monotonic()<deadline:
            futures={pool.submit(remote,*v,params,15):k for k,v in tasks.items()}
            for future in concurrent.futures.as_completed(futures):
                kind=futures[future]
                try: result=future.result()
                except Exception as error:
                    print(kind,"not verified:",type(error).__name__,flush=True)
                    continue
                if kind=="kafka":
                    values.update(result)
                    if result["kafka_quotes"]>=2 and result["dlq"]>=1:
                        values["invalid_blocked"]=int(values["rejected"]==1 and
                            result["kafka_invalid_market"]==0 and result["dlq"]==1)
                elif kind=="bronze":
                    values["bronze_rows"]=result
                elif same_quote(result,event):
                    values["spark_quotes"]=result["quote_count"]
                    values["mongo_verified"]=1
                publish()
            if values["kafka_quotes"]==2 and values["mongo_verified"]==1:
                values["duplicate_blocked"]=int(values["spark_quotes"]==1)
            if api_token and values["mongo_verified"]==1:
                try:
                    query=urllib.parse.urlencode({"symbol":params["symbol"],"granularity":"1m","limit":5})
                    status,body=http(args.app.rstrip("/")+"/api/analytics/market/series?"+query,
                                     headers={"Authorization":"Bearer "+api_token},timeout=5)
                    if status==200:
                        points=json.loads(body)["data"]["points"]
                        for p in points:
                            ts=datetime.fromisoformat(p["window_start"].replace("Z","+00:00"))
                            if ts==window and p.get("layer")=="speed" and p.get("quote_count")==1 and p.get("close")==event["payload"]["close_price"]:
                                values["api_verified"]=1
                except (OSError,ValueError,KeyError,TypeError):
                    pass
            publish()
            if (values["duplicate_blocked"]==1 and values["invalid_blocked"]==1
                and values["bronze_rows"]>=1 and (not api_token or values["api_verified"]==1)):
                break
            time.sleep(2)
    values["finished"]=1
    publish()
    print("Pending = not verified. Finished does not mean passed.",flush=True)
    return 0 if values["duplicate_blocked"]==values["invalid_blocked"]==1 else 1


if __name__=="__main__":
    raise SystemExit(main())
