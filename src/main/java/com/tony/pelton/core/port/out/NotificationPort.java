package com.tony.pelton.core.port.out;

/**
 * 감지된 신호를 외부 채널로 알리는 아웃바운드 포트.
 */
public interface NotificationPort {

	void send(String message);

}
