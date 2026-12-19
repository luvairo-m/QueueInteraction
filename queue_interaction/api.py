import asyncio
import json
from contextlib import asynccontextmanager
from pathlib import Path
from threading import Event, Thread
from uuid import UUID

import psycopg
from fastapi import FastAPI, HTTPException, Request, Response, status
from fastapi.exceptions import RequestValidationError
from starlette.responses import FileResponse
from starlette.staticfiles import StaticFiles

from . import broker, db, saga
from .contracts import JobAccepted, JobDone, JobInput, JobState

project_dir = Path(__file__).resolve().parent.parent


@asynccontextmanager
async def lifespan(app: FastAPI):
    db.initialize("api")

    stop = Event()
    consumer = Thread(
        target=broker.run, args=("api", broker.RESULTS, saga.EVENTS, saga.handle, stop), daemon=True,
    )

    consumer.start()
    app.state.consumer = consumer

    try:
        yield
    finally:
        stop.set()
        await asyncio.to_thread(consumer.join, 8)


app = FastAPI(title="CSV Check Queue", lifespan=lifespan)
app.mount("/assets", StaticFiles(directory=project_dir / "web" / "assets"), name="assets")


@app.get("/", response_class=FileResponse, include_in_schema=False)
def demo() -> FileResponse:
    return FileResponse(project_dir / "web" / "index.html", media_type="text/html")


@app.get("/demo/example.json", response_class=FileResponse, include_in_schema=False)
def demo_example() -> FileResponse:
    return FileResponse(project_dir / "examples" / "job.json", media_type="application/json")


@app.exception_handler(RequestValidationError)
async def invalid_request(_request: Request, error: RequestValidationError) -> Response:
    details = [
        {"loc": issue["loc"], "msg": issue["msg"], "type": issue["type"]}
        for issue in error.errors()
    ]

    return Response(
        content=json.dumps({"detail": details}, ensure_ascii=True),
        media_type="application/json",
        status_code=422,
    )


@app.exception_handler(psycopg.OperationalError)
async def unavailable(_request: Request, _error: psycopg.OperationalError) -> Response:
    return Response(status_code=503)


@app.get("/health")
def health(request: Request) -> dict[str, str]:
    if not request.app.state.consumer.is_alive():
        raise HTTPException(status_code=503, detail="Consumer stopped")

    with db.connect("api") as database:
        database.execute("SELECT 1")

    return {"status": "ok"}


@app.get("/quota")
def quota(response: Response) -> dict[str, int]:
    response.headers["Cache-Control"] = "no-store"

    with db.connect("api") as database:
        return database.execute(
            "SELECT capacity, reserved, spent, capacity - reserved - spent AS available FROM quota"
        ).fetchone()


@app.post("/jobs", status_code=status.HTTP_202_ACCEPTED)
def create_job(payload: JobInput, response: Response) -> JobAccepted:
    with db.connect("api") as database:
        accepted = saga.register(database, payload.csv)

    response.headers["Location"] = f"/jobs/{accepted.id}"

    return accepted


@app.get("/jobs/{job_id}", response_model_exclude_none=True)
def get_job(job_id: UUID, response: Response) -> JobDone | JobState:
    response.headers["Cache-Control"] = "no-store"

    with db.connect("api") as database:
        job = saga.get(database, job_id)

    if job is None:
        raise HTTPException(status_code=404, detail="Job not found")

    return job


@app.delete("/jobs/{job_id}", status_code=202, response_model_exclude_none=True)
def cancel_job(job_id: UUID) -> JobState:
    with db.connect("api") as database:
        job = saga.lock_job(database, job_id)

        if not job:
            raise HTTPException(status_code=404, detail="Job not found")

        saga.compensate(database, job)

        return saga.get(database, job_id)
