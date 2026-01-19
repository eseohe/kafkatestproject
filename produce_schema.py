from pydantic import BaseModel, Field

class ProduceMessage(BaseModel):
    message: str = Field(min_length=1, max_length=255, description="The message to be produced to the Kafka topic")