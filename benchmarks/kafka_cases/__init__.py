KAFKA_CASES = {
    "test_basic": [
        "kafka_cases.test_basic:TestFaststreamKafkaCase",
        "kafka_cases.test_basic:TestPureKafkaCase",
    ],
    "test_pydantic": [
        "kafka_cases.test_pydantic:TestFaststreamKafkaPydanticCase",
        "kafka_cases.test_pydantic:TestPureKafkaPydanticCase",
    ],
    "test_msgspec": [
        "kafka_cases.test_msgspec:TestFaststreamKafkaMsgspecCase",
        "kafka_cases.test_msgspec:TestPureKafkaMsgspecCase",
    ],
    "test_metrics": [
        "kafka_cases.test_metrics:TestFaststreamKafkaMetricsCase",
        "kafka_cases.test_metrics:TestPureKafkaMetricsCase",
    ],
    "test_sql": [
        "kafka_cases.test_sql:TestFaststreamKafkaSQLCase",
        "kafka_cases.test_sql:TestPureKafkaSQLCase",
    ],
}

__all__ = (
    "KAFKA_CASES",
)
