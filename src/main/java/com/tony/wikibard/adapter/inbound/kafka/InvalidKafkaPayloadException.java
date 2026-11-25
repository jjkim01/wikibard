package com.tony.wikibard.adapter.inbound.kafka;

/**
 * 다시 시도해도 같은 결과가 나는 Kafka 페이로드.
 */
public class InvalidKafkaPayloadException extends RuntimeException {

	public InvalidKafkaPayloadException(String message) {
		super(message);
	}

}
