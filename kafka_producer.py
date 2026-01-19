from kafka import KafkaProducer
from fastapi import HTTPException
from produce_schema import ProduceMessage
import json

KAFKA_BROKER = 'localhost:9092'
KAFKA_TOPIC = 'fastapi-topic'

PRODUCER_CLIENT_ID = 'fastapi-producer'

def serializer(message: ProduceMessage) -> str:
    return json.dumps(message).encode()

producer = KafkaProducer(bootstrap_servers=KAFKA_BROKER, value_serializer=serializer, client_id=PRODUCER_CLIENT_ID)

def produce_message(messageRequest: ProduceMessage):
    try:
        producer.send(KAFKA_TOPIC, json.dumps({"message": messageRequest.message}))
        producer.flush()
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error producing message: {e}")
