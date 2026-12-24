"""Optional gRPC interface over the same database-backed API logic."""
import json
import uuid
from concurrent.futures import ThreadPoolExecutor

import grpc
from fastapi import HTTPException,Response
from fastapi.encoders import jsonable_encoder
from pydantic import ValidationError

from .api import JobRequest,create_job,get_job
from .db import migrate
from . import scheduler_pb2 as messages
from . import scheduler_pb2_grpc as services


def fail(context,exc):
    mapping={404:grpc.StatusCode.NOT_FOUND,409:grpc.StatusCode.ALREADY_EXISTS,
             422:grpc.StatusCode.INVALID_ARGUMENT}
    context.abort(mapping.get(getattr(exc,"status_code",422),grpc.StatusCode.INTERNAL),
                  str(getattr(exc,"detail",exc)))


class Scheduler(services.SchedulerServicer):
    def SubmitJob(self,request,context):
        try:
            body=JobRequest(type=request.type,payload=json.loads(request.payload_json or "{}"),
                            priority=request.priority,max_retries=request.max_retries if request.HasField("max_retries") else 3)
            if len(request.idempotency_key)>255:
                raise ValueError("idempotency key too long")
            response=Response(status_code=201)
            job=create_job(body,response,request.idempotency_key or None)
            return messages.JobResponse(job_json=json.dumps(jsonable_encoder(job)),created=response.status_code==201)
        except (ValueError,ValidationError,HTTPException) as exc:
            fail(context,exc)

    def GetJob(self,request,context):
        try:
            job=get_job(uuid.UUID(request.job_id))
            return messages.JobResponse(job_json=json.dumps(jsonable_encoder(job)))
        except (ValueError,HTTPException) as exc:
            fail(context,exc)


if __name__=="__main__":
    migrate()
    server=grpc.server(ThreadPoolExecutor(max_workers=8))
    services.add_SchedulerServicer_to_server(Scheduler(),server)
    server.add_insecure_port("[::]:50051")
    server.start()
    server.wait_for_termination()
