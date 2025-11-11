# Inventory Service

Microservice for inventory/stock management in the e-commerce platform.

## Features
- Inventory tracking
- Stock reservation and deduction
- Low stock alerts
- Publishes inventory events to Kafka (inventory.low, inventory.out_of_stock, inventory.updated)

## Endpoints
- `GET /` - Health check
- `GET /inventory/{product_id}` - Get inventory for a product
- `POST /inventory` - Create or update inventory
- `POST /inventory/{product_id}/reserve` - Reserve inventory for an order
- `POST /inventory/{product_id}/deduct` - Deduct inventory after payment
- `POST /inventory/{product_id}/release` - Release reserved inventory
- `GET /inventory` - List all inventory

## Environment Variables
- `KAFKA_BOOTSTRAP_SERVERS` - Kafka broker address (default: localhost:9092)

## Running
```bash
pip install -r requirements.txt
python app.py
```

Service runs on port 8005

