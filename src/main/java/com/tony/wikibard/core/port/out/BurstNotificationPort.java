package com.tony.wikibard.core.port.out;

import com.tony.wikibard.core.model.BurstAlert;

/**
 * 감지한 속보와 그 요약 진행 상황을 외부 채널로 알리는 아웃바운드 포트.
 */
public interface BurstNotificationPort {

	void sendBurst(BurstAlert alert);

	/**
	 * 이미 보낸 속보의 관찰 카드 요약을 갱신하고, 요약에 걸린 시간을 함께 전달한다.
	 */
	void updateSummary(String wiki, String title, String summary, long elapsedMs);

	/**
	 * 관찰 카드의 요약 진행 상태를 갱신한다.
	 */
	void updateStatus(String wiki, String title, String status);

}
