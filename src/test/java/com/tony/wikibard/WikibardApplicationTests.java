package com.tony.wikibard;

import com.tony.wikibard.support.PostgresContainerConfiguration;
import com.tony.wikibard.support.TestcontainersConfiguration;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalManagementPort;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.ActiveProfiles;

import io.micrometer.core.instrument.MeterRegistry;

import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

// 컨테이너의 기본 비동기 제한을 짧게 줄여, 실시간 스트림이 그 제한에 걸리지 않는지 확인한다.
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
		properties = "spring.mvc.async.request-timeout=500ms")
@ActiveProfiles("test")
@Import({TestcontainersConfiguration.class, PostgresContainerConfiguration.class})
@Tag("integration")
class WikibardApplicationTests {

	@LocalServerPort
	private int port;

	@LocalManagementPort
	private int managementPort;

	@Autowired
	private MeterRegistry meterRegistry;

	@Test
	void contextLoads() {
	}

	@Test
	void exposesTheSummaryOutcomeMetric() throws Exception {
		HttpResponse<String> response = HttpClient.newHttpClient().send(
				HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + managementPort + "/actuator/metrics/wikibard.summary.outcome")).GET().build(),
				HttpResponse.BodyHandlers.ofString());

		assertEquals(200, response.statusCode());
		assertTrue(response.body().contains("\"wikibard.summary.outcome\""), response.body());
		assertTrue(response.body().contains("availableTags"), response.body());
		assertTrue(response.body().contains("\"result\""), response.body());
		assertFalse(meterRegistry.find("spring.kafka.listener").timers().isEmpty());

		HttpResponse<String> consume = HttpClient.newHttpClient().send(
				HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + managementPort + "/actuator/metrics/wikibard.consume.events")).GET().build(),
				HttpResponse.BodyHandlers.ofString());
		assertEquals(200, consume.statusCode());
	}


	@Test
	void keepsTheEventStreamOpenPastTheDefaultAsyncTimeout() throws Exception {
		HttpResponse<InputStream> response = HttpClient.newHttpClient().send(
				HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/api/stream/events")).GET().build(),
				HttpResponse.BodyHandlers.ofInputStream());
		assertEquals(200, response.statusCode());

		try (InputStream body = response.body()) {
			CompletableFuture<Void> ended = CompletableFuture.runAsync(() -> {
				try {
					while (body.read() != -1) {
						// 오는 데이터는 버리고 스트림이 닫히는지만 본다.
					}
				}
				catch (java.io.IOException ignored) {
					// 테스트가 끝나며 스트림을 닫으면 여기로 온다.
				}
			});

			assertThrows(TimeoutException.class, () -> ended.get(2, TimeUnit.SECONDS),
					"기본 비동기 제한(0.5초)이 지나도 스트림이 열려 있어야 합니다.");
		}
	}

	@Test
	void doesNotServeActuatorOnTheServicePort() throws Exception {
		HttpResponse<String> response = HttpClient.newHttpClient().send(
				HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/actuator/metrics")).GET().build(),
				HttpResponse.BodyHandlers.ofString());

		assertEquals(404, response.statusCode());
		assertTrue(managementPort != port);
	}

}
