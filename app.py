"""
Inventory Service - Handles stock management
Interacts with: Product Service, Order Service
Publishes to Kafka: inventory.low, inventory.out_of_stock, inventory.updated
"""
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from typing import Optional
import json
from kafka import KafkaProducer
import os
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(title="Inventory Service", version="1.0.0")

# Kafka setup
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# In-memory inventory store
inventory_db = {
    "1": {"product_id": "1", "quantity": 50, "reserved": 0},
    "2": {"product_id": "2", "quantity": 30, "reserved": 0},
    "3": {"product_id": "3", "quantity": 100, "reserved": 0},
    "4": {"product_id": "4", "quantity": 200, "reserved": 0},
    "5": {"product_id": "5", "quantity": 150, "reserved": 0},
}


class Inventory(BaseModel):
    product_id: str
    quantity: int
    reserved: int = 0


class InventoryUpdate(BaseModel):
    product_id: str
    quantity: int


class ReserveRequest(BaseModel):
    quantity: int
    order_id: str


@app.get("/")
def health_check():
    return {"service": "inventory-service", "status": "healthy"}


@app.get("/inventory/{product_id}", response_model=Inventory)
def get_inventory(product_id: str):
    """Get inventory for a product"""
    if product_id not in inventory_db:
        raise HTTPException(status_code=404, detail="Inventory not found")
    return inventory_db[product_id]


@app.post("/inventory", response_model=Inventory)
def create_inventory(inventory: InventoryUpdate):
    """Create or update inventory for a product"""
    if inventory.product_id not in inventory_db:
        inventory_db[inventory.product_id] = {
            "product_id": inventory.product_id,
            "quantity": inventory.quantity,
            "reserved": 0
        }
    else:
        inventory_db[inventory.product_id]["quantity"] = inventory.quantity
    
    # Check for low stock
    if inventory.quantity < 10:
        producer.send("inventory-events", {
            "event_type": "inventory.low",
            "product_id": inventory.product_id,
            "quantity": inventory.quantity
        })
    
    if inventory.quantity == 0:
        producer.send("inventory-events", {
            "event_type": "inventory.out_of_stock",
            "product_id": inventory.product_id
        })
    
    producer.send("inventory-events", {
        "event_type": "inventory.updated",
        "product_id": inventory.product_id,
        "quantity": inventory.quantity
    })
    
    return inventory_db[inventory.product_id]


@app.post("/inventory/{product_id}/reserve")
def reserve_inventory(product_id: str, reserve_request: ReserveRequest):
    """Reserve inventory for an order"""
    if product_id not in inventory_db:
        raise HTTPException(status_code=404, detail="Inventory not found")
    
    inventory = inventory_db[product_id]
    available = inventory["quantity"] - inventory["reserved"]
    
    if available < reserve_request.quantity:
        raise HTTPException(
            status_code=400,
            detail=f"Insufficient inventory. Available: {available}, Requested: {reserve_request.quantity}"
        )
    
    inventory["reserved"] += reserve_request.quantity
    
    logger.info(f"Inventory reserved: {product_id} - {reserve_request.quantity} units")
    return {"status": "reserved", "inventory": inventory}


@app.post("/inventory/{product_id}/deduct")
def deduct_inventory(product_id: str, reserve_request: ReserveRequest):
    """Deduct inventory after payment"""
    if product_id not in inventory_db:
        raise HTTPException(status_code=404, detail="Inventory not found")
    
    inventory = inventory_db[product_id]
    
    if inventory["reserved"] < reserve_request.quantity:
        raise HTTPException(status_code=400, detail="Reserved quantity mismatch")
    
    inventory["quantity"] -= reserve_request.quantity
    inventory["reserved"] -= reserve_request.quantity
    
    # Check for low stock
    if inventory["quantity"] < 10:
        producer.send("inventory-events", {
            "event_type": "inventory.low",
            "product_id": product_id,
            "quantity": inventory["quantity"]
        })
    
    if inventory["quantity"] == 0:
        producer.send("inventory-events", {
            "event_type": "inventory.out_of_stock",
            "product_id": product_id
        })
    
    producer.send("inventory-events", {
        "event_type": "inventory.updated",
        "product_id": product_id,
        "quantity": inventory["quantity"]
    })
    
    logger.info(f"Inventory deducted: {product_id} - {reserve_request.quantity} units")
    return {"status": "deducted", "inventory": inventory}


@app.post("/inventory/{product_id}/release")
def release_inventory(product_id: str, reserve_request: ReserveRequest):
    """Release reserved inventory (e.g., on order cancellation)"""
    if product_id not in inventory_db:
        raise HTTPException(status_code=404, detail="Inventory not found")
    
    inventory = inventory_db[product_id]
    
    if inventory["reserved"] < reserve_request.quantity:
        raise HTTPException(status_code=400, detail="Reserved quantity mismatch")
    
    inventory["reserved"] -= reserve_request.quantity
    
    logger.info(f"Inventory released: {product_id} - {reserve_request.quantity} units")
    return {"status": "released", "inventory": inventory}


@app.get("/inventory")
def list_inventory():
    """List all inventory"""
    return list(inventory_db.values())


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8005)

