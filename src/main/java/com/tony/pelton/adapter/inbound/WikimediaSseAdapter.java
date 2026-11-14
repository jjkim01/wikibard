package com.tony.pelton.adapter.inbound;

import com.tony.pelton.adapter.inbound.dto.WikimediaChangeDto;
import com.tony.pelton.config.KafkaConfig;
import com.tony.pelton.core.model.WikimediaChangeEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Flux;
import reactor.util.retry.Retry;
import reactor.util.retry.RetryBackoffSpec;
import tools.jackson.databind.ObjectMapper;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

@Component
@ConditionalOnProperty(name = "pelton.ingest.wikimedia.enabled", havingValue = "true", matchIfMissing = true)
public class WikimediaSseAdapter implements CommandLineRunner {

	private static final Logger log = LoggerFactory.getLogger(WikimediaSseAdapter.class);

	private static final String STREAM_URL = "https://stream.wikimedia.org/v2/stream/recentchange";

	private static final int MAX_IN_MEMORY_SIZE = 2 * 1024 * 1024;

	private final KafkaTemplate<String, String> kafkaTemplate;

	private final ObjectMapper objectMapper;

	private final WebClient webClient;

	public WikimediaSseAdapter(KafkaTemplate<String, String> kafkaTemplate, ObjectMapper objectMapper) {
		this.kafkaTemplate = kafkaTemplate;
		this.objectMapper = objectMapper;
		this.webClient = WebClient.builder()
				.codecs(configurer -> configurer.defaultCodecs().maxInMemorySize(MAX_IN_MEMORY_SIZE))
				.defaultHeader(HttpHeaders.USER_AGENT, "Pelton/0.0.1 (https://github.com/jjkim01/pelton)")
				.build();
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
		Flux.defer(() -> {
					awaitingFirst.set(true);
					return webClient.get()
							.uri(STREAM_URL)
							.accept(MediaType.TEXT_EVENT_STREAM)
							.retrieve()
							.bodyToFlux(new ParameterizedTypeReference<ServerSentEvent<String>>() {
							});
				})
				.doOnNext(sse -> {
					if (awaitingFirst.compareAndSet(true, false)) {
						log.info("[SSE] 연결됨 reconnect={}", connections.incrementAndGet());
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

	private void dispatch(ServerSentEvent<String> sse) {
		String body = sse.data();
		if (body == null || body.isBlank()) {
			return;
		}
		try {
			WikimediaChangeDto data = objectMapper.readValue(body, WikimediaChangeDto.class);
			WikimediaChangeEvent event = data.toDomain();
			String key = event.wiki() + ":" + event.title();
			String value = objectMapper.writeValueAsString(event);
			kafkaTemplate.send(KafkaConfig.WIKI_RECENTCHANGE_TOPIC, key, value)
					.whenComplete((result, ex) -> {
						if (ex != null) {
							log.warn("wiki-recentchange 발행에 실패했습니다. key={}", key, ex);
						}
					});
		}
		catch (RuntimeException ex) {
			log.warn("recentchange 이벤트를 건너뜁니다.", ex);
		}
	}

}
