import logging
import os
import json
import time

from confluent_kafka import Producer
from .db import connect, migrate
logging.basicConfig(level=logging.INFO)


def run():
    migrate()
    producer=Producer({"bootstrap.servers":os.getenv("KAFKA_BOOTSTRAP_SERVERS","localhost:29092"),
                       "enable.idempotence":True,"message.timeout.ms":5000})
    while True:
        try:
            with connect() as conn:
                row=conn.execute("SELECT * FROM job_outbox WHERE published_at IS NULL ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED").fetchone()
                if row:
                    outcome=[]
                    producer.produce("jobs",key=str(row["job_id"]),value=json.dumps({"job_id":str(row["job_id"]),"event_id":row["id"]}),on_delivery=lambda err,msg:outcome.append(err))
                    if producer.flush(6) or not outcome or outcome[0] is not None:
                        raise RuntimeError("Kafka delivery not acknowledged")
                    conn.execute("UPDATE job_outbox SET published_at=now() WHERE id=%s",(row["id"],))
            if not row:
                time.sleep(.5)
        except Exception:
            logging.exception("Outbox delivery failed; retrying")
            time.sleep(2)


if __name__=="__main__":
    run()
