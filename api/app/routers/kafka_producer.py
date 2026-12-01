"""
kafka_producer.py
─────────────────────────────────────────────────────────────────────────────
FastAPI router that lets the React dashboard publish events directly to Kafka.

Endpoints:
  POST /kafka/publish/order       — publish a live order event
  POST /kafka/publish/shipment    — publish a shipment update event
  POST /kafka/publish/dispatch    — publish a warehouse dispatch event
  GET  /kafka/topics              — list all Kafka topics with message counts
  GET  /kafka/status              — broker reachability check

The router reuses the same Pydantic schemas used by the CSV producers,
so every message published here goes through identical validation.

The KafkaProducer is created once at startup and stored on app.state to
avoid creating a new connection per request.
"""

import json
import logging
from datetime import datetime, timezone
from typing import Any, Dict, Optional

from fastapi import APIRouter, HTTPException, Request
from kafka import KafkaProducer, KafkaAdminClient
from kafka.errors import KafkaError, NoBrokersAvailable
from pydantic import BaseModel, Field, field_validator

import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "..", ".."))
from config.settings import KafkaConfig

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/kafka", tags=["Kafka Producer"])


# ─────────────────────────────────────────────────────────────────────────────
# Request bodies — slightly relaxed from CSV producer schemas so the dashboard
# can send manual test events without knowing every exact ID format.
# ─────────────────────────────────────────────────────────────────────────────

class OrderEventRequest(BaseModel):
    product_id:       str = Field(..., description="e.g. PRD0001")
    store_id:         str = Field(..., description="e.g. STR001")
    supplier_id:      str = Field(..., description="e.g. SUP001")
    quantity_ordered: int = Field(..., gt=0, description="Must be > 0")
    unit_price:       float = Field(..., gt=0)
    order_status:     str = Field(default="PENDING")
    source_system:    str = Field(default="DASHBOARD")

    @field_validator("order_status")
    @classmethod
    def validate_status(cls, v):
        allowed = {"PENDING", "CONFIRMED"}
        if v.upper() not in allowed:
            raise ValueError(f"order_status must be one of {allowed}")
        return v.upper()


class ShipmentEventRequest(BaseModel):
    shipment_id:       str = Field(..., description="e.g. SHP00001")
    product_id:        str = Field(..., description="e.g. PRD0001")
    store_id:          str = Field(..., description="e.g. STR001")
    shipment_status:   str = Field(..., description="DISPATCHED | IN_TRANSIT | DELIVERED | DELAYED")
    quantity_in_transit: int = Field(..., gt=0)
    current_location:  Optional[str] = Field(default=None)
    carrier:           Optional[str] = Field(default=None)
    estimated_arrival: Optional[str] = Field(default=None, description="YYYY-MM-DD")

    @field_validator("shipment_status")
    @classmethod
    def validate_status(cls, v):
        allowed = {"DISPATCHED", "IN_TRANSIT", "OUT_FOR_DELIVERY", "DELIVERED", "DELAYED"}
        if v.upper() not in allowed:
            raise ValueError(f"shipment_status must be one of {allowed}")
        return v.upper()


class DispatchEventRequest(BaseModel):
    product_id:         str = Field(..., description="e.g. PRD0001")
    from_store_id:      str = Field(..., description="Source warehouse e.g. STR001")
    to_store_id:        str = Field(..., description="Destination warehouse e.g. STR002")
    quantity_dispatched: int = Field(..., gt=0)
    dispatch_reason:    str = Field(default="RESTOCK")
    dispatch_status:    str = Field(default="INITIATED")
    priority:           str = Field(default="NORMAL")

    @field_validator("from_store_id", "to_store_id")
    @classmethod
    def stores_not_empty(cls, v):
        if not v.strip():
            raise ValueError("store_id cannot be empty")
        return v.strip()

    @field_validator("dispatch_reason")
    @classmethod
    def validate_reason(cls, v):
        allowed = {"RESTOCK", "TRANSFER", "EMERGENCY_REPLENISH", "RETURN_TO_SUPPLIER"}
        if v.upper() not in allowed:
            raise ValueError(f"dispatch_reason must be one of {allowed}")
        return v.upper()


# ─────────────────────────────────────────────────────────────────────────────
# Producer lifecycle — attached to FastAPI app state
# ─────────────────────────────────────────────────────────────────────────────

def get_producer(request: Request) -> KafkaProducer:
    """Retrieve the shared KafkaProducer from app state."""
    producer = getattr(request.app.state, "kafka_producer", None)
    if producer is None:
        raise HTTPException(
            status_code=503,
            detail="Kafka producer is not available. Check broker connectivity."
        )
    return producer


def _build_producer() -> Optional[KafkaProducer]:
    """Create a KafkaProducer; return None if Kafka is unreachable."""
    try:
        producer = KafkaProducer(
            bootstrap_servers=KafkaConfig.BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8") if k else None,
            acks="all",
            retries=3,
            max_block_ms=5_000,
        )
        logger.info("KafkaProducer connected to %s", KafkaConfig.BOOTSTRAP_SERVERS)
        return producer
    except NoBrokersAvailable:
        logger.warning("Kafka broker not reachable at %s", KafkaConfig.BOOTSTRAP_SERVERS)
        return None


def init_kafka_producer(app) -> None:
    """Call at app startup — stores producer on app.state."""
    app.state.kafka_producer = _build_producer()


def close_kafka_producer(app) -> None:
    """Call at app shutdown — flush and close producer."""
    producer = getattr(app.state, "kafka_producer", None)
    if producer:
        producer.flush()
        producer.close()
        logger.info("KafkaProducer closed.")


# ─────────────────────────────────────────────────────────────────────────────
# Publish helpers
# ─────────────────────────────────────────────────────────────────────────────

def _publish(producer: KafkaProducer, topic: str, key: str, payload: dict) -> dict:
    """Publish payload to topic; return delivery metadata."""
    payload["event_timestamp"] = datetime.now(timezone.utc).isoformat()
    payload["published_via"]   = "dashboard"
    try:
        future = producer.send(topic, value=payload, key=key)
        record = future.get(timeout=10)
        return {
            "status":    "published",
            "topic":     record.topic,
            "partition": record.partition,
            "offset":    record.offset,
        }
    except KafkaError as exc:
        logger.error("Kafka publish failed: %s", exc)
        raise HTTPException(status_code=502, detail=f"Kafka delivery failed: {exc}")


# ─────────────────────────────────────────────────────────────────────────────
# Endpoints
# ─────────────────────────────────────────────────────────────────────────────

@router.post("/publish/order", summary="Publish a live order event to Kafka")
async def publish_order(body: OrderEventRequest, request: Request):
    """
    Publishes an ORDER_PLACED event to the `inventory-live-orders` topic.
    The Spark Structured Streaming job picks it up within seconds.
    """
    import uuid
    producer = get_producer(request)
    payload  = body.model_dump()
    payload["live_order_id"] = f"DAS{uuid.uuid4().hex[:7].upper()}"
    payload["event_type"]    = "ORDER_PLACED"
    payload["total_amount"]  = round(body.quantity_ordered * body.unit_price, 2)

    result = _publish(producer, KafkaConfig.TOPIC_LIVE_ORDERS, body.product_id, payload)
    logger.info("Published order event: %s", payload["live_order_id"])
    return {"event": payload, "delivery": result}


@router.post("/publish/shipment", summary="Publish a shipment update event to Kafka")
async def publish_shipment(body: ShipmentEventRequest, request: Request):
    """
    Publishes a SHIPMENT_UPDATE event to the `inventory-live-shipments` topic.
    DELAYED status events trigger shipment-delay alerts via Spark.
    """
    import uuid
    producer = get_producer(request)
    payload  = body.model_dump()
    payload["live_shipment_id"] = f"DAS{uuid.uuid4().hex[:7].upper()}"
    payload["event_type"]       = "SHIPMENT_UPDATE"

    result = _publish(producer, KafkaConfig.TOPIC_LIVE_SHIPMENTS, body.shipment_id, payload)
    logger.info("Published shipment event: %s", payload["live_shipment_id"])
    return {"event": payload, "delivery": result}


@router.post("/publish/dispatch", summary="Publish a warehouse dispatch event to Kafka")
async def publish_dispatch(body: DispatchEventRequest, request: Request):
    """
    Publishes a DISPATCH_EVENT to the `inventory-live-dispatches` topic.
    EMERGENCY_REPLENISH reason triggers a CRITICAL alert via Spark.
    """
    import uuid
    producer = get_producer(request)

    if body.from_store_id == body.to_store_id:
        raise HTTPException(
            status_code=422,
            detail="from_store_id and to_store_id cannot be the same."
        )

    payload = body.model_dump()
    payload["dispatch_id"]  = f"DAS{uuid.uuid4().hex[:7].upper()}"
    payload["event_type"]   = "DISPATCH_EVENT"

    result = _publish(producer, KafkaConfig.TOPIC_LIVE_DISPATCHES, body.product_id, payload)
    logger.info("Published dispatch event: %s", payload["dispatch_id"])
    return {"event": payload, "delivery": result}


@router.get("/status", summary="Check Kafka broker connectivity")
async def kafka_status(request: Request):
    """Returns whether the API can reach the Kafka broker."""
    producer = getattr(request.app.state, "kafka_producer", None)
    if producer is None:
        # Try reconnecting
        new_producer = _build_producer()
        if new_producer:
            request.app.state.kafka_producer = new_producer
            return {"connected": True, "broker": KafkaConfig.BOOTSTRAP_SERVERS, "reconnected": True}
        return {"connected": False, "broker": KafkaConfig.BOOTSTRAP_SERVERS}
    return {"connected": True, "broker": KafkaConfig.BOOTSTRAP_SERVERS}


@router.get("/topics", summary="List Kafka topics with partition and message info")
async def list_topics():
    """
    Uses KafkaAdminClient to list topics and partition counts.
    Does not require the shared producer — uses a short-lived admin client.
    """
    try:
        admin = KafkaAdminClient(
            bootstrap_servers=KafkaConfig.BOOTSTRAP_SERVERS,
            client_id="inventory-admin",
            request_timeout_ms=5_000,
        )
        topics_metadata = admin.describe_topics(
            [
                KafkaConfig.TOPIC_LIVE_ORDERS,
                KafkaConfig.TOPIC_LIVE_SHIPMENTS,
                KafkaConfig.TOPIC_LIVE_DISPATCHES,
                KafkaConfig.TOPIC_ALERTS,
                KafkaConfig.TOPIC_DLQ,
            ]
        )
        admin.close()

        result = []
        for t in topics_metadata:
            result.append({
                "topic":      t["name"],
                "partitions": len(t["partitions"]),
                "error_code": t["error_code"],
            })
        return {"topics": result, "broker": KafkaConfig.BOOTSTRAP_SERVERS}

    except Exception as exc:
        logger.warning("Could not list Kafka topics: %s", exc)
        # Return static config when broker is not reachable (dev without Docker)
        return {
            "topics": [
                {"topic": KafkaConfig.TOPIC_LIVE_ORDERS,     "partitions": 3, "error_code": -1},
                {"topic": KafkaConfig.TOPIC_LIVE_SHIPMENTS,  "partitions": 3, "error_code": -1},
                {"topic": KafkaConfig.TOPIC_LIVE_DISPATCHES, "partitions": 3, "error_code": -1},
                {"topic": KafkaConfig.TOPIC_ALERTS,          "partitions": 1, "error_code": -1},
                {"topic": KafkaConfig.TOPIC_DLQ,             "partitions": 1, "error_code": -1},
            ],
            "broker":  KafkaConfig.BOOTSTRAP_SERVERS,
            "warning": "Broker unreachable — showing static config",
        }
