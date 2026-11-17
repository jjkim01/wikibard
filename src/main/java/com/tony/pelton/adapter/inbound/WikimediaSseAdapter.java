package com.tony.pelton.adapter.inbound;

import com.tony.pelton.adapter.inbound.dto.WikimediaChangeDto;
import com.tony.pelton.adapter.support.KafkaTopics;
import com.tony.pelton.adapter.support.PeltonMeters;
import com.tony.pelton.core.model.WikimediaChangeEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.client.WebClientResponseException;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.util.retry.Retry;
import reactor.util.retry.RetryBackoffSpec;
import tools.jackson.databind.ObjectMapper;

import io.micrometer.core.instrument.MeterRegistry;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

@Component
@ConditionalOnProperty(name = "pelton.ingest.wikimedia.enabled", havingValue = "true", matchIfMissing = true)
public class WikimediaSseAdapter implements CommandLineRunner {

	private static final Logger log = LoggerFactory.getLogger(WikimediaSseAdapter.class);

	private static final int MAX_IN_MEMORY_SIZE = 2 * 1024 * 1024;

	private final KafkaTemplate<String, String> kafkaTemplate;

	private final ObjectMapper objectMapper;

	private final String streamUrl;

	private final WebClient webClient;

	private final MeterRegistry meterRegistry;

	private final AtomicReference<String> lastEventId = new AtomicReference<>();

	private Disposable subscription;

	@Autowired
	public WikimediaSseAdapter(
			KafkaTemplate<String, String> kafkaTemplate,
			ObjectMapper objectMapper,
			@Value("${pelton.ingest.wikimedia.url:https://stream.wikimedia.org/v2/stream/recentchange}") String streamUrl,
			MeterRegistry meterRegistry) {
		this(kafkaTemplate, objectMapper, streamUrl, defaultWebClient(), meterRegistry);
	}

	WikimediaSseAdapter(
			KafkaTemplate<String, String> kafkaTemplate,
			ObjectMapper objectMapper,
			String streamUrl,
			WebClient webClient,
			MeterRegistry meterRegistry) {
		this.kafkaTemplate = kafkaTemplate;
		this.objectMapper = objectMapper;
		this.streamUrl = streamUrl;
		this.webClient = webClient;
		this.meterRegistry = meterRegistry;
		PeltonMeters.register(meterRegistry);
	}

	private static WebClient defaultWebClient() {
		return WebClient.builder()
				.codecs(configurer -> configurer.defaultCodecs().maxInMemorySize(MAX_IN_MEMORY_SIZE))
				.defaultHeader(HttpHeaders.USER_AGENT, "Pelton/0.0.1 (https://github.com/jjkim01/pelton)")
				.build();
	}

	static boolean isWikipedia(String serverName) {
		if (serverName == null || !serverName.endsWith(".wikipedia.org")) {
			return false;
		}
		return !"test.wikipedia.org".equals(serverName) && !"test2.wikipedia.org".equals(serverName);
	}

	static RetryBackoffSpec reconnectSpec() {
		return Retry.backoff(Long.MAX_VALUE, Duration.ofSeconds(1))
				.maxBackoff(Duration.ofMinutes(1))
				.jitter(0.5)
				.transientErrors(true);
	}

	@Override
	public void run(String... args) {
		AtomicLong connections = new AtomicLong();
		AtomicBoolean awaitingFirst = new AtomicBoolean(true);
		subscription = Flux.defer(() -> {
					awaitingFirst.set(true);
					String resumeFrom = lastEventId.get();
					return webClient.get()
							.uri(streamUrl)
							.headers(headers -> {
								if (resumeFrom != null) {
									headers.set("Last-Event-ID", resumeFrom);
								}
							})
							.accept(MediaType.TEXT_EVENT_STREAM)
							.retrieve()
							.bodyToFlux(new ParameterizedTypeReference<ServerSentEvent<String>>() {
							});
				})
				.doOnNext(sse -> {
					if (awaitingFirst.compareAndSet(true, false)) {
						long seen = connections.incrementAndGet();
						PeltonMeters.sseConnection(meterRegistry);
						if (seen == 1L) {
							log.info("[SSE] 연결됨");
						}
						else {
							log.info("[SSE] 재연결됨 reconnect={}", seen - 1L);
						}
					}
				})
				.doOnError(error -> {
					if (error instanceof WebClientResponseException response && response.getStatusCode().is4xxClientError()) {
						lastEventId.set(null);
						log.warn("[SSE] 서버가 이어 받기 위치를 거절했습니다. 최신 위치부터 다시 받습니다. status={}",
								response.getStatusCode().value());
					}
				})
				.retryWhen(reconnectSpec().doBeforeRetry(signal -> {
					Throwable failure = signal.failure();
					log.warn("Wikimedia SSE 연결이 끊겼습니다. 재연결합니다. attempt={} cause={}",
							signal.totalRetriesInARow() + 1,
							failure.getClass().getName() + ": " + failure.getMessage());
				}))
				.filter(sse -> sse.data() != null)
				.subscribe(
						this::dispatch,
						error -> log.error("Wikimedia SSE 스트림이 종료되었습니다.", error));
	}

	void dispose() {
		Disposable current = subscription;
		if (current != null) {
			current.dispose();
		}
	}

	private void dispatch(ServerSentEvent<String> sse) {
		String body = sse.data();
		if (body == null || body.isBlank()) {
			return;
		}
		try {
			WikimediaChangeDto data = objectMapper.readValue(body, WikimediaChangeDto.class);
			if (!isWikipedia(data.serverName())) {
				PeltonMeters.ingest(meterRegistry, PeltonMeters.FILTERED);
				// 걸러낸 이벤트도 스트림 위치는 진행한다. 재연결 때 같은 이벤트를 다시 받지 않기 위해서다.
				remember(sse);
				return;
			}
			WikimediaChangeEvent event = data.toDomain();
			String key = event.wiki() + ":" + event.title();
			String value = objectMapper.writeValueAsString(event);
			kafkaTemplate.send(KafkaTopics.WIKI_RECENTCHANGE_TOPIC, key, value)
					.whenComplete((result, ex) -> {
						if (ex != null) {
							PeltonMeters.ingestPublishFailure(meterRegistry);
							log.warn("wiki-recentchange 발행에 실패했습니다. key={}", key, ex);
						}
					});
			PeltonMeters.ingest(meterRegistry, PeltonMeters.PUBLISHED);
			// 발행 성공 콜백까지 기다리지 않는다. send를 호출한 직후의 스트림 위치를 기억한다.
			remember(sse);
		}
		catch (RuntimeException ex) {
			PeltonMeters.ingest(meterRegistry, PeltonMeters.PARSE_FAILED);
			log.warn("recentchange 이벤트를 건너뜁니다.", ex);
		}
	}

	private void remember(ServerSentEvent<String> sse) {
		String id = sse.id();
		if (id != null && !id.isBlank()) {
			lastEventId.set(id);
		}
	}

}
