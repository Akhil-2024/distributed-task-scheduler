"""Kafka wakes workers; the priority queue lives in PostgreSQL."""
import logging
import os
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

from confluent_kafka import Consumer, KafkaException
from redis import Redis
from redis.exceptions import RedisError

from .db import claim, finish, migrate, recover
from .tasks import execute

logging.basicConfig(level=logging.INFO)
log=logging.getLogger(__name__)


def run():
    worker_id=str(uuid.uuid4())
    cache=Redis.from_url(os.getenv("REDIS_URL","redis://localhost:6379/0"),socket_connect_timeout=1,socket_timeout=1)
    consumer=Consumer({"bootstrap.servers":os.getenv("KAFKA_BOOTSTRAP_SERVERS","localhost:29092"),
                       "group.id":"scheduler-python-workers","auto.offset.reset":"earliest","enable.auto.commit":False})
    consumer.subscribe(["jobs"])
    try:
        while True:
            try:
                # Short leader election lease reduces redundant recovery scans. DB is authoritative.
                try:
                    leader=cache.set("scheduler:recovery",worker_id,nx=True,ex=5)
                except RedisError:
                    leader=True
                if leader:
                    recover()
                # Always poll Kafka while idle; duplicate notifications are safe.
                try:
                    msg=consumer.poll(0)
                    if msg is not None and not msg.error():
                        consumer.commit(message=msg,asynchronous=True)
                except KafkaException:
                    log.warning("Kafka unavailable; using database polling")
                job=claim(worker_id)
                if not job:
                    time.sleep(.5)
                    continue
                try:
                    result=execute(job["type"],job["payload"])
                except Exception as exc:
                    finish(job,error=exc)
                else:
                    finish(job,result=result)
            except Exception:
                log.exception("Worker operation failed; retrying")
                time.sleep(1)
    finally:
        consumer.close()


if __name__=="__main__":
    migrate()
    with ThreadPoolExecutor(max_workers=int(os.getenv("WORKER_CONCURRENCY","4"))) as pool:
        futures=[pool.submit(run) for _ in range(int(os.getenv("WORKER_CONCURRENCY","4")))]
        for f in futures:
            f.result()
