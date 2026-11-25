package com.tony.wikibard.support;

import com.tony.wikibard.core.model.BurstAlert;
import com.tony.wikibard.core.port.out.BurstNotificationPort;

public class NoopBurstNotificationPort implements BurstNotificationPort {

	@Override
	public void sendBurst(BurstAlert alert) {
	}

	@Override
	public void updateSummary(String wiki, String title, String summary, long elapsedMs) {
	}

	@Override
	public void updateStatus(String wiki, String title, String status) {
	}

}
