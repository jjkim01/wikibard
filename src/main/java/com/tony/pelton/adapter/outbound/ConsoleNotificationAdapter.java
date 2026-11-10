package com.tony.pelton.adapter.outbound;

import com.tony.pelton.core.port.out.NotificationPort;
import org.springframework.stereotype.Component;

@Component
public class ConsoleNotificationAdapter implements NotificationPort {

	@Override
	public void send(String message) {
		System.out.println(message);
	}

}
