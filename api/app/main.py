"""DataFlowX API Gateway — the Producer in the Producer-Consumer pipeline."""
import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from app.database import Base, engine
from app.kafka_producer import flush, get_producer
from app.routers import datasets, metrics, search, upload, ws

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("dataflowx.api")


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Create tables if they don't exist (fine for dev; use Alembic in prod).
    Base.metadata.create_all(bind=engine)
    get_producer()  # warm the Kafka connection
    logger.info("DataFlowX API started.")
    yield
    flush()
    logger.info("DataFlowX API shutting down.")


app = FastAPI(
    title="DataFlowX API",
    description="Distributed data processing platform — API Gateway (Producer).",
    version="0.1.0",
    lifespan=lifespan,
)

# Allow the React dashboard (any origin in dev) to call the API.
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(upload.router)
app.include_router(datasets.router)
app.include_router(search.router)
app.include_router(metrics.router)
app.include_router(ws.router)


@app.get("/", tags=["health"])
def root():
    return {"service": "DataFlowX API", "status": "ok", "docs": "/docs"}


@app.get("/health", tags=["health"])
def health():
    return {"status": "healthy"}
