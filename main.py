from fastapi import FastAPI, BackgroundTasks
from kafka.admin import KafkaAdminClient, NewTopic
from kafka_producer import produce_message
from contextlib import asynccontextmanager
from produce_schema import ProduceMessage

KAFKA_BROKER_URL = 'localhost:9092'
KAFKA_TOPIC = 'fastapi-topic'
KAFKA_ADMIN_CLIENT = 'fast-api-admin-client'

@asynccontextmanager
async def lifespan(app: FastAPI):
    admin_client = KafkaAdminClient(bootstrap_servers=KAFKA_BROKER_URL, client_id=KAFKA_ADMIN_CLIENT)
    if not KAFKA_TOPIC in admin_client.list_topics():
        new_topic = NewTopic(name=KAFKA_TOPIC, num_partitions=1, replication_factor=1)
        admin_client.create_topics(new_topics=[new_topic], validate_only=False)
    yield
    admin_client.close()

app = FastAPI(lifespan=lifespan)

@app.get("/")
async def read_root():
    return {"message": "Welcome to the Kafka FastAPI service"}

@app.post("/produce/message")
async def produce_message_endpoint(messageRequest: ProduceMessage, background_tasks: BackgroundTasks):
    background_tasks.add_task(produce_message, messageRequest)
    return {"message": "Message is being produced"}