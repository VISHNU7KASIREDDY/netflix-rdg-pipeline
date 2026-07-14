# producer/__init__.py
from producer.kafka.producer import KafkaEventProducer, get_producer
__all__ = ["KafkaEventProducer", "get_producer"]
