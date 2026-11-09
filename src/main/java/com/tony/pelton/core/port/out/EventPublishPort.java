package com.tony.pelton.core.port.out;

/**
 * 도메인 이벤트를 비동기 파이프라인으로 발행하는 아웃바운드 포트.
 */
public interface EventPublishPort {

	void publish(String topic, String key, Object payload);

}
