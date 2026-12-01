package com.tony.wikibard.adapter.inbound.wikimedia;

import com.tony.wikibard.adapter.shared.WikibardMeters;
import com.tony.wikibard.core.model.ArticleEdit;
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
import reactor.core.publisher.Mono;
import reactor.util.retry.Retry;
import reactor.util.retry.RetryBackoffSpec;
import tools.jackson.databind.ObjectMapper;

import io.micrometer.core.instrument.MeterRegistry;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

@Component
@ConditionalOnProperty(name = "wikibard.ingest.wikimedia.enabled", havingValue = "true", matchIfMissing = true)
public class WikimediaSseIngestAdapter implements CommandLineRunner {

	private static final Logger log = LoggerFactory.getLogger(WikimediaSseIngestAdapter.class);

	private static final int MAX_IN_MEMORY_SIZE = 2 * 1024 * 1024;

	/**
	 * 읽기 타임아웃. 마지막으로 무언가를 받은 뒤 이 시간 동안 이벤트도 주석 줄도 오지 않으면 연결이 조용히 끊긴
	 * 것으로 보고 다시 연결한다. 2026-12-01에 recentchange 스트림을 5분 쟀을 때 초당 28.6건이 왔고 이벤트 사이
	 * 최대 간격은 1.38초였으므로, 30초 침묵은 정상 상황에서 생기지 않는다.
	 * (같은 스트림을 중계하는 Listen to Wikipedia의 wikimon도 읽기 타임아웃을 30초로 둔다.)
	 */
	static final Duration READ_TIMEOUT = Duration.ofSeconds(30);

	private final KafkaTemplate<String, String> kafkaTemplate;

	private final ObjectMapper objectMapper;

	private final String streamUrl;

	private final String topic;

	private final WebClient webClient;

	private final MeterRegistry meterRegistry;

	private final Duration readTimeout;

	private final RetryBackoffSpec reconnect;

	private final AtomicReference<String> lastEventId = new AtomicReference<>();

	private Disposable subscription;

	@Autowired
	public WikimediaSseIngestAdapter(
			KafkaTemplate<String, String> kafkaTemplate,
			ObjectMapper objectMapper,
			@Value("${wikibard.ingest.wikimedia.url:https://stream.wikimedia.org/v2/stream/recentchange}") String streamUrl,
			@Value("${wikibard.kafka.topic.recent-change}") String topic,
			MeterRegistry meterRegistry) {
		this(kafkaTemplate, objectMapper, streamUrl, topic, defaultWebClient(), meterRegistry);
	}

	WikimediaSseIngestAdapter(
			KafkaTemplate<String, String> kafkaTemplate,
			ObjectMapper objectMapper,
			String streamUrl,
			String topic,
			WebClient webClient,
			MeterRegistry meterRegistry) {
		this(kafkaTemplate, objectMapper, streamUrl, topic, webClient, meterRegistry, READ_TIMEOUT, reconnectSpec());
	}

	WikimediaSseIngestAdapter(
			KafkaTemplate<String, String> kafkaTemplate,
			ObjectMapper objectMapper,
			String streamUrl,
			String topic,
			WebClient webClient,
			MeterRegistry meterRegistry,
			Duration readTimeout,
			RetryBackoffSpec reconnect) {
		this.readTimeout = readTimeout;
		this.reconnect = reconnect;
		this.kafkaTemplate = kafkaTemplate;
		this.objectMapper = objectMapper;
		this.streamUrl = streamUrl;
		this.topic = topic;
		this.webClient = webClient;
		this.meterRegistry = meterRegistry;
	}

	private static WebClient defaultWebClient() {
		return WebClient.builder()
				.codecs(configurer -> configurer.defaultCodecs().maxInMemorySize(MAX_IN_MEMORY_SIZE))
				.defaultHeader(HttpHeaders.USER_AGENT, "Wikibard/0.0.1 (https://github.com/jjkim01/wikibard)")
				.build();
	}

	static boolean isWikipedia(String serverName) {
		if (serverName == null || !serverName.endsWith(".wikipedia.org")) {
			return false;
		}
		return !"test.wikipedia.org".equals(serverName) && !"test2.wikipedia.org".equals(serverName);
	}

	/**
	 * 지수 백오프로 다시 연결한다. 1초부터 실패할 때마다 대기를 두 배로 늘리되 1분을 넘기지 않고, 포기하지 않는다.
	 * 연속 실패만 세므로(transientErrors) 연결에 성공하면 다음 장애는 다시 1초부터 시작한다.
	 */
	static RetryBackoffSpec reconnectSpec() {
		return reconnectSpec(Duration.ofSeconds(1), Duration.ofMinutes(1));
	}

	static RetryBackoffSpec reconnectSpec(Duration firstBackoff, Duration maxBackoff) {
		return Retry.backoff(Long.MAX_VALUE, firstBackoff)
				.maxBackoff(maxBackoff)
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
							})
							// 하트비트 주석도 이벤트로 들어오므로, 아무것도 오지 않는 침묵만 시간 초과가 된다
							.timeout(readTimeout)
							// 서버가 오류 없이 스트림을 끝내도 재연결 흐름을 타도록 오류로 바꾼다
							.concatWith(Mono.error(StreamEndedException::new));
				})
				.doOnNext(sse -> {
					if (awaitingFirst.compareAndSet(true, false)) {
						long seen = connections.incrementAndGet();
						WikibardMeters.sseConnection(meterRegistry);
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
				.retryWhen(reconnect.doBeforeRetry(signal -> {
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

	/**
	 * 원천 스트림이 오류 없이 끝났음을 알린다. 재연결 흐름(retryWhen)으로 넘기기 위한 신호다.
	 */
	static final class StreamEndedException extends RuntimeException {

		StreamEndedException() {
			super("Wikimedia SSE 스트림이 종료되었습니다.");
		}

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
				WikibardMeters.ingest(meterRegistry, WikibardMeters.FILTERED);
				// 걸러낸 이벤트도 스트림 위치는 진행한다. 재연결 때 같은 이벤트를 다시 받지 않기 위해서다.
				remember(sse);
				return;
			}
			ArticleEdit event = data.toDomain();
			String key = event.wiki() + ":" + event.title();
			String value = objectMapper.writeValueAsString(event);
			kafkaTemplate.send(topic, key, value)
					.whenComplete((result, ex) -> {
						if (ex != null) {
							WikibardMeters.ingestPublishFailure(meterRegistry);
							log.warn("wiki-recentchange 발행에 실패했습니다. key={}", key, ex);
						}
					});
			WikibardMeters.ingest(meterRegistry, WikibardMeters.PUBLISHED);
			// 발행 성공 콜백까지 기다리지 않는다. send를 호출한 직후의 스트림 위치를 기억한다.
			remember(sse);
		}
		catch (RuntimeException ex) {
			WikibardMeters.ingest(meterRegistry, WikibardMeters.PARSE_FAILED);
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
