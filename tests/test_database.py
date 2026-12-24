"""Integration tests against a fresh, isolated PostgreSQL database."""
import os
import unittest
from concurrent.futures import ThreadPoolExecutor
from fastapi.testclient import TestClient
from app.api import app
from app.db import connect,claim,finish,recover


@unittest.skipUnless(os.getenv("RUN_DB_TESTS")=="1","requires isolated PostgreSQL")
class DatabaseTests(unittest.TestCase):
    def test_scheduler(self):
        with TestClient(app) as client:
            data={"type":"sum","payload":{"numbers":[1,2]},"priority":10}
            def create(_):
                return client.post("/jobs",json=data,headers={"Idempotency-Key":"concurrent-key"})
            with ThreadPoolExecutor(max_workers=6) as pool:
                responses=list(pool.map(create,range(6)))
            self.assertCountEqual([r.status_code for r in responses],[201,200,200,200,200,200])
            job_id=responses[0].json()["id"]
            self.assertEqual(len({r.json()["id"] for r in responses}),1)
            self.assertEqual(client.post("/jobs",json={"type":"noop"},headers={"Idempotency-Key":"concurrent-key"}).status_code,409)
            low=client.post("/jobs",json={"type":"noop","priority":1}).json()["id"]
            with ThreadPoolExecutor(max_workers=2) as pool:
                jobs=list(pool.map(claim,["worker-1","worker-2"]))
            self.assertEqual({str(j["id"]) for j in jobs},{job_id,low})
            job=next(j for j in jobs if str(j["id"])==job_id)
            self.assertTrue(finish(job,result={"sum":3}))
            self.assertFalse(finish(job,result={"sum":999}))
            self.assertEqual(client.get("/jobs/"+job_id).json()["result"],{"sum":3})
            stale=next(j for j in jobs if str(j["id"])==low)
            with connect() as conn:
                conn.execute("UPDATE jobs SET lease_until=now()-interval '1 second' WHERE id=%s",(stale["id"],))
            self.assertEqual(recover(),1)
            fresh=claim("replacement")
            self.assertNotEqual(fresh["claim_token"],stale["claim_token"])
            self.assertFalse(finish(stale,result={"stale":True}))
            self.assertTrue(finish(fresh,result={"ok":True}))
            failed=client.post("/jobs",json={"type":"fail","max_retries":0}).json()["id"]
            self.assertTrue(finish(claim("failed"),error="test"))
            self.assertEqual(client.get("/jobs/"+failed).json()["status"],"DEAD")
            self.assertEqual(client.post("/jobs/"+failed+"/retry").status_code,200)
            self.assertEqual(client.delete("/jobs/"+failed).json()["status"],"CANCELLED")
