"""Run against the Docker Compose scheduler stack."""
import json
import time
import urllib.request
import urllib.error
import uuid


def api(path,method="GET",body=None,key=None):
    headers={"Content-Type":"application/json"}
    if key:
        headers["Idempotency-Key"]=key
    req=urllib.request.Request("http://localhost:8081"+path,method=method,headers=headers,
                               data=json.dumps(body).encode() if body is not None else None)
    try:
        with urllib.request.urlopen(req,timeout=10) as resp:
            return resp.status,json.load(resp)
    except urllib.error.HTTPError as exc:
        return exc.code,json.load(exc)


def await_status(job_id, expected):
    for _ in range(90):
        _,row=api("/jobs/"+job_id)
        if row["status"]==expected:
            return row
        time.sleep(1)
    raise AssertionError((job_id,expected,row))


data={"type":"sum","payload":{"numbers":[100,200,300]},"priority":10}
key=uuid.uuid4().hex
status,job=api("/jobs","POST",data,key)
assert status==201
status,duplicate=api("/jobs","POST",data,key)
assert status==200 and duplicate["id"]==job["id"]
assert api("/jobs","POST",{"type":"noop"},key)[0]==409
assert await_status(job["id"],"SUCCESS")["result"]=={"sum":600}
status,failed=api("/jobs","POST",{"type":"fail","max_retries":1})
assert status==201
assert await_status(failed["id"],"DEAD")["retry_count"]==2
assert api("/jobs/"+failed["id"]+"/retry","POST")[0]==200
print("PASS: submission, deduplication, result, retry and DEAD handling")
