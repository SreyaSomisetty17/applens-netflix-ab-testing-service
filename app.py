"""
A/B testing framework
"""
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from typing import Optional, List
import httpx
import json
from kafka import KafkaProducer
import os
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(title="Ab Testing Service", version="1.0.0")

# Kafka setup
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)



# Service URLs
ANALYTICS_SERVICE_URL = os.getenv("ANALYTICS_SERVICE_URL", "http://localhost:9012")
FEATURE_FLAG_SERVICE_URL = os.getenv("FEATURE_FLAG_SERVICE_URL", "http://localhost:9043")

# In-memory data store (for demo purposes)
data_db = {}


@app.get("/")
def health_check():
    return {"service": "applens-netflix-ab-testing-service", "status": "healthy", "port": 9044}


@app.get("/health")
def detailed_health():
    return {
        "service": "applens-netflix-ab-testing-service",
        "status": "healthy",
        "port": 9044,
        "version": "1.0.0"
    }



@app.post("/api/ab-test")
def call_ab_test():
    """Call applens-netflix-analytics-service service"""
    try:
        with httpx.Client() as client:
            response = client.post(f"{ANALYTICS_SERVICE_URL}/analytics/ab-test", json={})
            response.raise_for_status()
            return response.json()
    except httpx.RequestError as e:
        logger.error(f"Error calling applens-netflix-analytics-service: {e}")
        raise HTTPException(status_code=503, detail="applens-netflix-analytics-service unavailable")


@app.get("/api/flags/{flag_name}")
def call_flags(flag_name: str = "default"):
    """Call applens-netflix-feature-flag-service service"""
    try:
        with httpx.Client() as client:
            response = client.get(f"{FEATURE_FLAG_SERVICE_URL}/flags/{flag_name}")
            response.raise_for_status()
            return response.json()
    except httpx.RequestError as e:
        logger.error(f"Error calling applens-netflix-feature-flag-service: {e}")
        raise HTTPException(status_code=503, detail="applens-netflix-feature-flag-service unavailable")


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=9044)
