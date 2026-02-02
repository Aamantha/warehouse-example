from google.cloud import pubsub_v1
import json

project_id = "your-project-id"
topic_id   = "erp-transactions"

publisher = pubsub_v1.PublisherClient()
topic_path = publisher.topic_path(project_id, topic_id)

# Your ERP record
transaction = {
    "transaction_id": "TXN006",
    "store_id": "S003",
    "customer_id": "C1006",
    "event_type": "purchase",
    "amount": 23.00,
    "currency": "USD",
    "timestamp": "2025-10-19T09:11:34Z"
}

data = json.dumps(transaction).encode("utf-8")  # Must be bytes

# Optional: add attributes for easier filtering / joining
attributes = {
    "transaction_id": transaction["transaction_id"],
    "customer_id": transaction.get("customer_id", ""),
    "event_type": transaction["event_type"]
}

# Optional: ordering key (if you enable ordered delivery on the subscription)
ordering_key = transaction.get("customer_id", "")  # group messages per customer

try:
    future = publisher.publish(
        topic_path,
        data=data,
        ordering_key=ordering_key,          # optional
        **attributes                        # unpacks the dict as attributes
    )
    pubsub_message_id = future.result()     # This is the auto-generated message_id
    print(f"Published message {pubsub_message_id} with transaction_id {transaction['transaction_id']}")
except Exception as e:
    print(f"Publish failed: {e}")