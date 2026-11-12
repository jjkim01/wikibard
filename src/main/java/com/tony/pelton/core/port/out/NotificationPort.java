package com.tony.pelton.core.port.out;

/**
 * 감지된 신호를 외부 채널로 알리는 아웃바운드 포트.
 */
public interface NotificationPort {

	void send(String message);

	/**
	 * 속보 문구와 함께 관찰 카드에 올릴 요약을 보낸다.
	 * 요약이 비어 있으면 구현은 통계 문구만 전달하면 된다.
	 */
	default void send(String message, String summary) {
		send(message);
	}

	/**
	 * 이미 보낸 속보의 관찰 카드 요약을 나중에 갱신한다.
	 */
	default void updateSummary(String wiki, String title, String summary) {
	}

	/**
	 * 이미 보낸 속보의 관찰 카드 요약을 나중에 갱신하고, 요약에 걸린 시간을 함께 전달한다.
	 * 시간을 쓰지 않는 구현은 기존 메서드로 넘어간다.
	 */
	default void updateSummary(String wiki, String title, String summary, long elapsedMs) {
		updateSummary(wiki, title, summary);
	}

	/**
	 * 관찰 카드의 요약 진행 상태를 갱신한다.
	 */
	default void updateStatus(String wiki, String title, String status) {
	}

}
