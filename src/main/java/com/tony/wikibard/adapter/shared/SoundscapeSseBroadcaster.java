package com.tony.wikibard.adapter.shared;

import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter.SseEventBuilder;
import tools.jackson.databind.ObjectMapper;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

/**
 * 브라우저 사운드스케이프 클라이언트에 편집과 속보를 흘려 보낸다.
 *
 * <p>Servlet 응답 쓰기는 블로킹이라, 이벤트를 부르는 Kafka 리스너 스레드에서 직접 보내면 데이터를 읽지 않는
 * 연결 하나가 리스너 스레드를 붙잡아 모든 편집 처리가 멈출 수 있다. 그래서 연결마다 크기가 정해진 대기열과
 * 전용 가상 스레드를 두고, 리스너 스레드는 대기열에 넣기만 한다. 대기열이 가득 찬 연결은 따라오지 못하는
 * 연결로 보고 끊는다. 동시 연결 수에는 상한을 두고, 연결에는 시간 제한을 둔다(브라우저 EventSource는 끊기면
 * 스스로 다시 연결한다). 프록시가 조용한 연결을 끊지 않도록, 그리고 끊긴 연결을 알아내도록 15초마다 주석
 * 줄을 보낸다(WHATWG HTML 표준 SSE 작성 지침).
 */
@Component
public class SoundscapeSseBroadcaster {

	static final int MAX_CLIENTS = 200;

	static final int CLIENT_QUEUE_CAPACITY = 256;

	static final Duration CONNECTION_TIMEOUT = Duration.ofMinutes(30);

	static final Duration HEARTBEAT_INTERVAL = Duration.ofSeconds(15);

	private static final Logger log = LoggerFactory.getLogger(SoundscapeSseBroadcaster.class);

	private final Set<Client> clients = ConcurrentHashMap.newKeySet();

	private final ObjectMapper objectMapper;

	private final Supplier<SseEmitter> emitterFactory;

	private final int maxClients;

	private final int queueCapacity;

	private final ExecutorService senders = Executors.newVirtualThreadPerTaskExecutor();

	private final ScheduledExecutorService heartbeat = Executors.newSingleThreadScheduledExecutor(runnable -> {
		Thread thread = new Thread(runnable, "sse-heartbeat");
		thread.setDaemon(true);
		return thread;
	});

	@Autowired
	public SoundscapeSseBroadcaster(ObjectMapper objectMapper) {
		this(objectMapper, () -> new SseEmitter(CONNECTION_TIMEOUT.toMillis()), MAX_CLIENTS, CLIENT_QUEUE_CAPACITY,
				HEARTBEAT_INTERVAL);
	}

	SoundscapeSseBroadcaster(
			ObjectMapper objectMapper,
			Supplier<SseEmitter> emitterFactory,
			int maxClients,
			int queueCapacity,
			Duration heartbeatInterval) {
		this.objectMapper = objectMapper;
		this.emitterFactory = emitterFactory;
		this.maxClients = maxClients;
		this.queueCapacity = queueCapacity;
		long period = heartbeatInterval.toMillis();
		heartbeat.scheduleAtFixedRate(this::sendHeartbeat, period, period, TimeUnit.MILLISECONDS);
	}

	@PreDestroy
	public void closeAll() {
		heartbeat.shutdownNow();
		for (Client client : List.copyOf(clients)) {
			remove(client);
		}
		senders.shutdownNow();
	}

	/**
	 * 새 연결을 받는다. 동시 연결이 상한에 닿았으면 빈 값을 돌려준다.
	 */
	public synchronized Optional<SseEmitter> subscribe() {
		if (clients.size() >= maxClients) {
			return Optional.empty();
		}
		SseEmitter emitter = emitterFactory.get();
		Client client = new Client(emitter, new ArrayBlockingQueue<>(queueCapacity));
		clients.add(client);
		emitter.onCompletion(() -> remove(client));
		emitter.onTimeout(() -> remove(client));
		emitter.onError(error -> remove(client));
		client.sender = senders.submit(() -> drain(client));
		return Optional.of(emitter);
	}

	public void broadcastEdit(String wiki, String title, String user, boolean bot, Long changeSize) {
		send("edit", new EditPayload(wiki, title, user, bot, changeSize));
	}

	public void broadcastBurst(UUID burstId, String title, String wiki, String message, String summary) {
		send("burst", new BurstPayload(burstId, title, wiki, message, summary));
	}

	public void broadcastSummary(String wiki, String title, String summary, long elapsedMs) {
		send("summary", new SummaryPayload(wiki, title, summary, elapsedMs));
	}

	public void broadcastStatus(String wiki, String title, String status) {
		send("summary_status", new SummaryStatusPayload(wiki, title, status));
	}

	int clientCount() {
		return clients.size();
	}

	private void send(String eventName, Object payload) {
		String json;
		try {
			json = objectMapper.writeValueAsString(payload);
		}
		catch (RuntimeException ex) {
			log.warn("사운드스케이프 이벤트를 직렬화하지 못했습니다.", ex);
			return;
		}
		for (Client client : clients) {
			enqueue(client, SseEmitter.event().name(eventName).data(json));
		}
	}

	private void sendHeartbeat() {
		for (Client client : clients) {
			enqueue(client, SseEmitter.event().comment("keepalive"));
		}
	}

	private void enqueue(Client client, SseEventBuilder event) {
		if (!client.queue.offer(event)) {
			log.warn("[SSE] 이벤트를 따라오지 못하는 연결을 끊습니다. 대기열 {}건이 가득 찼습니다.", queueCapacity);
			remove(client);
		}
	}

	private void drain(Client client) {
		try {
			while (!client.closed.get()) {
				SseEventBuilder event = client.queue.take();
				client.emitter.send(event);
			}
		}
		catch (InterruptedException ex) {
			Thread.currentThread().interrupt();
		}
		catch (Exception ex) {
			remove(client);
		}
	}

	private void remove(Client client) {
		if (!clients.remove(client) || !client.closed.compareAndSet(false, true)) {
			return;
		}
		Future<?> sender = client.sender;
		if (sender != null) {
			sender.cancel(true);
		}
		try {
			client.emitter.complete();
		}
		catch (RuntimeException ignored) {
			// 이미 닫힌 연결은 목록에서만 빼면 된다.
		}
	}

	private static final class Client {

		private final SseEmitter emitter;

		private final BlockingQueue<SseEventBuilder> queue;

		private final AtomicBoolean closed = new AtomicBoolean(false);

		private volatile Future<?> sender;

		private Client(SseEmitter emitter, BlockingQueue<SseEventBuilder> queue) {
			this.emitter = emitter;
			this.queue = queue;
		}

	}

	private record EditPayload(String wiki, String title, String user, boolean bot, Long changeSize) {
	}

	private record BurstPayload(UUID burstId, String title, String wiki, String message, String summary) {
	}

	private record SummaryPayload(String wiki, String title, String summary, long elapsedMs) {
	}

	private record SummaryStatusPayload(String wiki, String title, String status) {
	}

}
