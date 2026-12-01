"""
main.py — FastAPI application entry point.
"""

from contextlib import asynccontextmanager
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from api.app.routers import products, inventory, alerts, reports
from api.app.routers.kafka_producer import (
    router as kafka_router,
    init_kafka_producer,
    close_kafka_producer,
)


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Startup: connect Kafka producer
    init_kafka_producer(app)
    yield
    # Shutdown: flush + close Kafka producer
    close_kafka_producer(app)


app = FastAPI(
    title="Smart Inventory Management API",
    description=(
        "REST + WebSocket API for the Smart Inventory Management System.\n\n"
        "Includes a **Kafka Producer** endpoint (`/kafka`) so the React dashboard "
        "can publish live order, shipment, and dispatch events directly to Kafka."
    ),
    version="1.0.0",
    docs_url="/docs",
    redoc_url="/redoc",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:3000", "http://localhost:5173", "*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(products.router)
app.include_router(inventory.router)
app.include_router(alerts.router)
app.include_router(reports.router)
app.include_router(kafka_router)


@app.get("/", tags=["Health"])
async def root():
    return {
        "status":  "ok",
        "service": "Smart Inventory Management API",
        "version": "1.0.0",
    }


@app.get("/health", tags=["Health"])
async def health():
    return {"status": "healthy"}
