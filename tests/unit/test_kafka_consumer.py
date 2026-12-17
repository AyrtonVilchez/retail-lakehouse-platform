from src.streaming.kafka_consumer import (
    get_kafka_stream_options,
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC,
    KAFKA_SECRET_SCOPE,
)


class MockSecrets:
    def get(self, scope, key):
        secrets = {
            "kafka-api-key": "test-api-key",
            "kafka-api-secret": "test-api-secret",
        }

        assert scope == KAFKA_SECRET_SCOPE
        return secrets[key]


class MockDbutils:
    secrets = MockSecrets()


def test_kafka_stream_options_structure():
    options = get_kafka_stream_options(MockDbutils())

    expected_options = {
        "kafka.bootstrap.servers",
        "subscribe",
        "kafka.security.protocol",
        "kafka.sasl.mechanism",
        "kafka.sasl.jaas.config",
        "startingOffsets",
        "failOnDataLoss",
    }

    assert set(options.keys()) == expected_options


def test_kafka_stream_options_connection():
    options = get_kafka_stream_options(MockDbutils())

    assert options["kafka.bootstrap.servers"] == KAFKA_BOOTSTRAP_SERVERS
    assert options["subscribe"] == KAFKA_TOPIC
    assert options["kafka.security.protocol"] == "SASL_SSL"
    assert options["kafka.sasl.mechanism"] == "PLAIN"


def test_kafka_stream_options_authentication():
    options = get_kafka_stream_options(MockDbutils())

    jaas_config = options["kafka.sasl.jaas.config"]

    assert 'username="test-api-key"' in jaas_config
    assert 'password="test-api-secret"' in jaas_config
    assert (
        "kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule"
        in jaas_config
    )


def test_kafka_stream_options_starting_offsets():
    options = get_kafka_stream_options(MockDbutils())

    assert options["startingOffsets"] == "earliest"
    assert options["failOnDataLoss"] == "false"
