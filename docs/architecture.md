# 위키바드 (Wikibard) 아키텍처

> **기본 패키지**: `com.tony.wikibard`  
> **기반 기술**: Spring Boot 4.1.2, Java 21, WebFlux, Kafka, Redis, PostgreSQL(JPA, Flyway), Servlet SSE, Web Audio, Spring AI

README의 요약 다이어그램을 어댑터 단위로 풀어 쓴 문서입니다. 구간별 소요 시간은 README의 [측정](../README.md#측정) 절에 정리했습니다.

---

## 1. 전체 흐름

```mermaid
flowchart TD
    WM[Wikimedia EventStreams<br/>recentchange SSE] -->|WebClient SSE| SSEIN[WikimediaSseIngestAdapter]
    SSEIN -->|key = wiki:title| T1[(Kafka<br/>wiki-recentchange<br/>P=3)]
    T1 --> KC[WikimediaEditKafkaListener<br/>본문 ns=0, edit/new 필터]
    KC -->|DetectEditBurstUseCase| CORE[EditBurstDetectionService<br/>순수 Java 코어]
    CORE -->|EditBroadcastPort| BC[SoundscapeSseBroadcaster<br/>adapter.shared]
    CORE <-->|WindowStateStorePort| REDIS[(Redis ZSET<br/>RedisWindowStateAdapter)]
    CORE -->|BurstTaskOutboxPort.saveDetected| HIST[BurstTaskOutboxJpaAdapter]
    HIST --> PG[(PostgreSQL<br/>burst_history + burst_task_outbox)]
    CORE -->|BurstNotificationPort.sendBurst| NOTI[SseBurstNotificationAdapter]
    NOTI -->|burst 이벤트| BC
    PG --> RELAY[BurstTaskRelayScheduler<br/>1초 주기, RelayBurstTasksUseCase]
    RELAY -->|BurstTaskPublishPort| PUB[KafkaBurstTaskPublishAdapter]
    PUB -->|key = wiki:title| T2[(Kafka<br/>wiki-burst-summary<br/>P=1)]
    T2 --> BSC[BurstSummaryKafkaListener<br/>concurrency=1, 실패 시 2초 뒤 1회 재시도, 소진 시 DLT와 통계 폴백]
    BSC -->|BurstSummaryUseCase| SUM[BurstSummaryService]
    SUM -->|ArticleSummaryPort| AI[SpringAiSummaryAdapter]
    AI -->|revisions + compare| MW[MediaWiki API]
    AI -->|ChatClient| LLM[Groq OpenAI 호환 API]
    SUM -->|summary_status / summary| NOTI
    SUM -->|recordProcessing, recordSummary| HIST
    BC -->|GET /api/stream/events| UI[static/index.html<br/>Howler + 로컬 샘플 4단계]
    UI -->|POST /api/stream/burst/retry| CTRL[SoundscapeController]
    CTRL -->|BurstSummaryUseCase.enqueue| SUM
    HC[BurstHistoryController<br/>GET /api/bursts] -->|BurstHistoryQueryUseCase| HIST
    BSC -.->|재시도 소진| SUMDLT["wiki-burst-summary.DLT"]
```

수집은 WebClient SSE로 하고, Kafka 토픽 `wiki-recentchange`(파티션 3, 복제 1)에 넣습니다. 본문 편집은 브라우저에 `edit` 이벤트로 바로 보내고, 속보 여부는 코어가 Redis ZSET 슬라이딩 윈도우로 판정합니다. 속보로 판정되면 이력의 요약 대기 행과 요약 작업을 PostgreSQL에 한 트랜잭션으로 저장한 뒤, LLM을 기다리지 않고 같은 호출 안에서 통계 문구를 SSE `burst`로 보냅니다. 요약 작업은 릴레이(3.8절)가 `wiki-burst-summary`(파티션 1, 복제 1)로 내보내고, 요약 컨슈머가 한 건씩 처리합니다.

`WikimediaEditKafkaListener`는 `concurrency`를 지정하지 않아 컨테이너 기본값 1을 씁니다. 그룹 `wikibard-group`의 컨슈머 스레드 하나가 `wiki-recentchange` 파티션 3개를 모두 읽습니다(2026-11-23 테스트 로그에서 한 컨슈머가 `wiki-recentchange-0`, `-1`, `-2`를 함께 할당받은 것을 확인). 그래서 편집은 한 스레드에서 차례로 처리되고, 속보 하나의 이력·아웃박스 쓰기가 늦어지면(DB 장애 중 최대 1초) 그동안 모든 편집 처리가 기다립니다. 메시지 키가 `wiki:title`이므로 스레드를 늘려도 같은 문서의 편집은 한 파티션에서 순서대로 처리됩니다.

수집 어댑터(`WikimediaSseIngestAdapter`)는 코어를 거치지 않고 Kafka `wiki-recentchange`에 직접 발행합니다. 이 토픽이 코어 입력 큐이고, 판정은 컨슈머가 `DetectEditBurstUseCase`로 시작하므로, 수집기는 입력 큐의 생산자로 보고 포트를 두지 않았습니다. 수집 단계의 지표와 재연결 정책이 모두 이 어댑터 안에 있어 코어에 올릴 업무 규칙이 없습니다.

원천 SSE는 본문을 문자열로 받아 한 건씩 파싱하고, 파싱에 실패한 한 건은 로그를 남기고 건너뜁니다. `server_name`이 `*.wikipedia.org`가 아니면 수집 단계에서 버리고 Kafka에 넣지 않습니다. `test.wikipedia.org`와 `test2.wikipedia.org`도 버립니다. 연결이 끊기면 `Retry.backoff`(1초부터 최대 1분, 지터 0.5, `transientErrors(true)`)로 재연결합니다. 백오프는 연속 실패 횟수 기준이라, 이벤트를 받은 뒤의 끊김은 다시 1초부터입니다. Wikimedia는 서버에서 약 15분마다 연결을 끊습니다(출처: wikitech EventStreams 문서). 첫 연결은 `[SSE] 연결됨`, 그 뒤는 `[SSE] 재연결됨 reconnect={k}`(k는 재연결 횟수, 1부터)를 남기고, `Last-Event-ID`로 이어 받습니다. `wikibard.ingest.wikimedia.enabled=false`이면 수집 어댑터를 띄우지 않습니다.

---

## 2. 수집과 속보 판정

창의 시각은 이벤트 필드 `timestamp`가 아니라, `EditBurstDetectionService.detect`가 호출된 시점의 주입한 `Clock`의 현재 시각(`clock.millis()`)입니다.

### 2.1 1차 필터

`WikimediaEditKafkaListener`가 코어에 넘기기 전에 거릅니다.

- `namespace == 0`
- `type`이 `edit` 또는 `new`
- 위키 식별자가 `wiki`로 끝남
- `wikidatawiki`, `commonswiki`는 이름으로 제외

수집 단계(`WikimediaSseIngestAdapter.isWikipedia`)에서 `server_name`이 `*.wikipedia.org`인 이벤트만 Kafka로 넣고, 이 컨슈머 필터는 그 뒤의 방어선입니다. 여기까지 도달한 편집은 코어가 판정에 앞서 `EditBroadcastPort`로 화면에 내보냅니다(구현은 `SseEditBroadcastAdapter`). 봇이면 Level 0, 사람이면 Level 1입니다.

### 2.2 속보 조건

같은 위키의 같은 문서에 대해 아래를 순서대로 봅니다. 하나라도 만족하지 않으면 알리지 않습니다.

- 최근 5분 편집 3회 이상 (`count >= 3`)
- 최근 5분 고유 편집자 2명 이상. 멤버가 `event.user()`라서 봇 계정도 고유 편집자 수에 포함됩니다. `user`가 없으면 빈 문자열 멤버 하나로 합쳐져, 이름 없는 편집자가 여럿이어도 1명으로 셉니다.
- 사람 편집 1회 이상. `userCount = count - botCount`가 0이면 알리지 않으며, 이 경우 쿨다운도 걸지 않습니다.
- 같은 문서의 쿨다운 5분. 키는 `wiki:burst:cooldown:{wiki}:{title}`이고, 값은 앱 `Clock` 기준 until입니다. 키가 없으면 `SET NX PX`로 한 인스턴스만 잡고, 키가 남아 있어도 until이 now보다 작거나 같으면 다시 엽니다. `PX`는 Redis 서버 시계로 키를 지우는 안전망입니다.

같은 제목이 최근 5분 안에 서로 다른 위키 2곳 이상에서 편집되면 접두어는 `[🚨 위키 글로벌 속보]`, 아니면 `[ℹ️ 위키 속보]`입니다. 글로벌 키의 멤버는 위키 코드이고, 제목 문자열이 같아야 묶입니다.

속보가 확정되면 코어는 `burstId`(UUID)를 만들고, 이력의 요약 대기 행과 `BurstTask`를 한 트랜잭션으로 저장한 뒤(`BurstTaskOutboxPort.saveDetected`) `BurstNotificationPort.sendBurst(BurstAlert)`로 통계 카드를 보냅니다. 저장하지 못하면 카드를 `FAILED`로 바꾸고 통계 문구로 확정합니다. `BurstTask`는 아웃박스 릴레이(3.8절)가 큐로 내보냅니다. 알림은 레벨(`LOCAL`/`GLOBAL`), 위키, 제목을 구조화된 값으로 받으므로 문구를 파싱하지 않습니다. 요약 결과는 이 시점의 알림에 들어가지 않습니다.

### 2.3 Redis 연산

이벤트 한 건의 윈도우는 `redis/window_observe.lua` 한 번(`EVALSHA`)입니다.

- KEYS: 문서, 봇, 사용자, 글로벌
- ARGV: now, from, member, user, wiki, 봇 여부(`1`/`0`), ttl 600000ms
- 문서 키에 `ZADD`와 `PEXPIRE`를 하고, 봇 편집이면 봇 키에도 같습니다. 이어서 사용자 키와 글로벌 키를 기록합니다.
- 네 키 모두 `ZREMRANGEBYSCORE key -inf (from`으로 score가 from보다 작은 항목만 지운 뒤, `ZCOUNT key from now`로 양 끝을 포함해 셉니다.
- 반환은 편집 수, 고유 사용자 수, 봇 편집 수, 활성 위키 수입니다. 봇 키에 기록이 없어도 봇 편집 수는 0입니다.

쿨다운은 `redis/cooldown_acquire.lua` 한 번입니다. KEYS[1]은 `wiki:burst:cooldown:{wiki}:{title}`, ARGV는 now와 ttl(ms)입니다. `SET key until NX PX ttl`이 되면 1을 반환합니다. 키가 이미 있으면 저장된 until이 없거나 now보다 작거나 같을 때만 다시 `SET`하고 1을 반환하며, 아니면 0입니다. 서로 다른 연결의 클라이언트 둘이 같은 키를 동시에 잡을 때 하나만 획득하는 것을 `RedisCooldownAdapterIT`로 확인합니다.

스크립트가 윈도우 키 4개를 한 번에 다루므로 Redis Cluster에서는 그 키들이 같은 슬롯이어야 합니다. 지금은 단일 노드를 전제로 합니다.

### 2.4 사운드

브라우저 `index.html`이 Howler.js로 녹음된 샘플을 재생합니다.

| 단계 | 이벤트 | 음원 |
| :--- | :--- | :--- |
| Level 0 | 봇 편집 | `sounds/clav` 저음량 샘플. 재생 간격은 코드 상수 140ms |
| Level 1 | 사람 일반 편집 | `sounds/celesta`. 음은 문서 제목 해시로 고름 |
| Level 2 | 단일 언어 속보 `local` | `sounds/swells/swell1.mp3` |
| Level 3 | 글로벌 속보 `global` | `swells/swell2.mp3`, `swells/swell3.mp3` 중 무작위 |

---

## 3. 요약 큐

### 3.1 위키 본문

요약 어댑터는 편집 횟수만큼 diff를 부르지 않습니다. 한 번의 요약 시도에서 MediaWiki API는 최대 2회 호출합니다.

1. `action=query&prop=revisions`로 리비전 목록 1회 (`rvlimit`는 편집 횟수와 50 중 작은 값)
2. 가장 오래된 리비전의 `parentid`와 최신 `revid`가 다르면 `action=compare` 1회

둘이 같거나 식별자가 없으면 compare는 호출하지 않습니다. compare HTML에서는 추가된 줄만 모아 500자로 자르고, 삭제된 줄은 넣지 않습니다. 가져온 리비전이 최근 5분 편집과 정확히 같지는 않을 수 있습니다.

### 3.2 토픽과 컨슈머

`wiki-burst-summary`는 파티션 1, 복제 1입니다. `BurstSummaryKafkaListener`의 리스너 그룹은 `wikibard-burst-summary-group`이고 `concurrency = 1`입니다. 같은 컨슈머 그룹에서 이 파티션을 읽는 스레드가 하나이므로, 그 그룹 안에서는 LLM 호출이 한 건씩 이어집니다. 자바 락으로 동시 호출을 막지는 않습니다.

Kafka 자체는 at-least-once로 전달하므로, 리밸런스나 재시작으로 같은 작업이 다시 처리될 수 있습니다. 재시도를 소진한 메시지는 `.DLT`로 넘어가고, 그 오프셋은 커밋되어 같은 메시지는 다시 처리하지 않습니다.

요약 작업은 이 토픽에 오르기 전에 PostgreSQL 아웃박스에 먼저 저장됩니다(3.8절). 메모리 큐 대신 이 토픽에 두므로, 앱을 재시작해도 아직 커밋되지 않은 작업은 다시 받을 수 있습니다. 다만 다음 경우에는 작업을 다시 받지 못합니다.

- `spring.kafka.consumer.auto-offset-reset=latest`라서, 그룹에 커밋된 오프셋이 없으면 시작 이후의 메시지만 받습니다.
- 파싱에 실패한 메시지는 재시도 없이 `.DLT` 토픽으로 보냅니다.
- 브로커 토픽 복제는 1입니다.
- `kafkaTemplate.send`가 실패하면 발행 어댑터가 실패한 future를 돌려주고, 릴레이(3.8절)가 그 작업을 아웃박스에 남긴 채 다음 회차에 다시 발행합니다. 카드를 `FAILED`로 두고 통계 문구로 확정하는 것은 아웃박스에 저장하지 못했을 때(`BurstSummaryService.enqueue`, `EditBurstDetectionService`)입니다.

컨슈머는 작업을 읽어 큐 대기를 기록하고 `BurstSummaryUseCase.summarize`를 부릅니다. 서비스는 `updateStatus(..., "PROCESSING")`을 보내고 이력에 시도를 기록한 뒤 `ArticleSummaryPort.summarize`를 한 번 호출합니다. 결과가 비면 바로 `task.stats()`로 `updateSummary`합니다. 모델 호출이 예외면 에러 핸들러가 2초 뒤 1회 재시도하고, 소진되면 DLT에 발행한 뒤 `fallBackToStats`로 `updateSummary(stats, 0)`과 이력 확정을 합니다. 요약 1회는 계산상 최대 약 21초(위키 3초 × 2 + LLM 15초)이고, 한 작업의 점유 시간은 계산상 최대 약 44초(21초 × 2 + 2초)입니다. 큐 대기는 `[BURST-TASK-QUEUE] wait=...ms`로, 리비전·diff·LLM 구간은 `[BURST-PERF]`로 남기며, 합계가 5초 이상이면 warn, 아니면 info로 기록합니다. 재시도마다 `[KAFKA-RETRY]`를 남깁니다.

### 3.3 모델

Spring AI OpenAI 스타터를 쓰고, 베이스 URL과 모델은 설정으로 바꿉니다. 기본 모델은 `openai/gpt-oss-120b`이고 `GROQ_AI_MODEL`로 바꿀 수 있습니다. 키는 `GROQ_API_KEY`로 받습니다. 키가 없거나 요약할 재료가 없으면 빈 문자열을 돌려주고 컨슈머가 바로 통계 문구로 폴백합니다. 재료 수집 단계에서 난 예외도 재료 없음으로 보고 빈 문자열을 돌려줍니다. 모델 호출 단계의 예외만 `SummaryUnavailableException`으로 감싸 재시도 대상이 됩니다. 설정은 `spring.ai.openai.timeout=15s`, `spring.ai.openai.max-retries=0`입니다.

### 3.4 카드 상태와 재시도

서버가 SSE로 보내는 상태 값은 `PROCESSING`과 `FAILED`뿐이며, 이벤트 이름은 `summary_status`입니다. 요약 본문은 `summary` 이벤트로 문구와 `elapsedMs`를 보냅니다.

`(AI 대기 중)`, `(AI 분석 중...)`, `(AI 요약 · Xs)`, `(통계 요약)`, `[재시도]`는 브라우저 `index.html`이 정합니다. 받은 문구가 카드에 이미 있는 통계 문구와 같으면 통계 폴백으로 보고 재시도 버튼을 붙입니다.

`POST /api/stream/burst/retry`는 JSON `wiki`, `title`, `editCount`, `stats`와 선택 필드 `burstId`로 `BurstTask`를 다시 큐에 넣습니다. 화면이 `burst` 이벤트의 `burstId`를 카드에 보관했다가 되돌려 보내므로, 재시도는 같은 이력 행을 이어 갱신합니다. 인증이나 속도 제한은 없습니다.

### 3.5 종료

`server.shutdown=graceful`이고 `spring.lifecycle.timeout-per-shutdown-phase=15s`입니다. `SoundscapeSseBroadcaster.closeAll`은 `@PreDestroy`에서 등록된 `SseEmitter`를 모두 `complete()`한 뒤 목록을 비웁니다. 오래 열린 SSE 연결이 종료 단계를 붙잡지 않게 하려는 처리입니다. 종료 시간을 재는 자동 테스트는 없고, 수동 실행(2026-11-17, README의 수동 E2E 검증)에서 SIGTERM 종료가 한 번은 3초, 한 번은 19초 걸렸습니다. 19초의 원인은 조사하지 않았습니다.

### 3.6 실패 처리

| 토픽 | DLT | 재시도 | 재시도 불가 예외 |
| :--- | :--- | :--- | :--- |
| `wiki-recentchange` | `wiki-recentchange.DLT` | 2회. 200ms부터 배수 2, 최대 간격 1초 | `JacksonException`, `InvalidKafkaPayloadException` |
| `wiki-burst-summary` | `wiki-burst-summary.DLT` | 1회, 간격 2초 | 같음 |
| 그 밖의 토픽 | 원본 이름 + `.DLT` | 0회 | 같음 |

프레임워크 기본 재시도 불가 예외(`DeserializationException`, `ClassCastException` 등)는 그대로입니다. 파티션 수는 원본과 같습니다.

### 3.7 지표

미터 이름과 태그는 [실행 중 지표](../README.md#실행-중-지표)에 있습니다. 기록 위치는 다음과 같습니다.

- `BurstSummaryKafkaListener.consume`은 큐 대기를 기록하고, 유스케이스가 돌려준 결과로 빈 요약이면 `stats_empty`, 성공이면 `ai`와 소요를 기록합니다. `SummaryUnavailableException`이면 outcome을 남기지 않습니다. `giveUp`은 작업을 읽었을 때만 `stats_exhausted`를 기록한 뒤 `fallBackToStats`를 부릅니다.
- `KafkaBurstTaskPublishAdapter`는 발행이 실패하면 로그를 남기고 실패한 future를 돌려줍니다. 다시 시도할지는 릴레이가 정합니다.
- `BurstTaskOutboxJpaAdapter`는 저장이 실패하면 `wikibard.history.write.failures`(`record_detected` 또는 `outbox_save`)와 `stats_publish_failed`를 올리고 false를 돌려줍니다. 카드와 이력의 폴백은 코어가 합니다.
- `BurstTaskRelayScheduler`는 릴레이 결과로 `wikibard.outbox.relayed`를 올리고, 발행 실패나 아웃박스 예외면 `wikibard.outbox.relay.failures`를 올립니다.
- `BurstHistoryJpaAdapter`는 쓰기 실패를 삼키면서 `wikibard.history.write.failures`를 `operation` 태그로 올립니다.
- `KafkaErrorHandlingConfig`의 재시도 리스너는 `wikibard.kafka.delivery.failures`를, recoverer는 `deadLetter.accept`가 예외 없이 끝난 뒤에 `wikibard.kafka.dlt`를 올린 다음 `giveUp`을 부릅니다. 위 두 토픽이 아니면 태그를 만들지 않습니다.
- `WikimediaSseIngestAdapter.dispatch`는 `send`를 호출하면 `published`, 위키백과가 아니면 `filtered`, 파싱 예외면 `parse_failed`입니다. 발행 콜백이 실패하면 `wikibard.ingest.publish.failures`를 따로 올립니다. 연결의 첫 이벤트에서 `wikibard.ingest.sse.connections`를 올립니다. 빈 본문은 세지 않습니다.
- `WikimediaEditKafkaListener.consume`은 본문이 아니면 `skipped`, `detect`가 예외 없이 끝나면 `article`입니다.

한 요약 작업은 `wikibard.summary.outcome` 중 하나로 끝납니다. 형식이 깨진 페이로드는 outcome 없이 DLT 카운터만 오릅니다. 수동 재시도로 다시 넣은 작업은 새 작업으로 셉니다.

### 3.8 아웃박스와 릴레이

감지한 속보의 이력 행과 요약 작업 행(`burst_task_outbox`)은 한 트랜잭션으로 저장합니다. 앱이 감지와 Kafka 발행 사이에 죽어도 둘 중 하나만 남지 않습니다. 수동 재시도(`POST /api/stream/burst/retry`)는 이력은 건드리지 않고 작업 행만 저장합니다.

`BurstTaskRelayScheduler`가 `wikibard.outbox.relay-delay-ms`(기본 1000) 간격으로 `RelayBurstTasksUseCase.relayPending`을 부릅니다. 간격은 한 회차가 끝난 뒤부터 재므로 회차가 겹치지 않습니다. 코어의 `BurstTaskRelayService`는 아웃박스에서 최대 50건을 저장 순서(`id`)대로 읽어 `BurstTaskPublishPort`로 발행하고, 브로커 응답(최대 10초)을 받으면 그 행을 지웁니다.

- **실패**: 한 작업의 발행이 실패하면 그 회차를 멈추고 남은 작업은 다음 회차로 미룹니다. 브로커가 죽었을 때 작업마다 10초를 기다리지 않으려는 선택입니다. 아웃박스를 읽거나 지우지 못하면 스케줄러가 로그와 `wikibard.outbox.relay.failures`만 남기고 다음 회차에 다시 시도합니다.
- **전달 보장**: 적어도 한 번입니다. 발행 직후 행을 지우기 전에 앱이 죽으면 같은 작업이 두 번 나가고, 요약이 한 번 더 돌며 `summary_attempts`가 하나 늘 수 있습니다. 요약 결과는 id 기준 단일 UPDATE로 덮어쓰므로 행이 늘지 않고 마지막 결과로 남습니다.
- **DB 장애**: 아웃박스 저장이 실패하면 이력과 요약 작업이 모두 남지 않습니다. 코어는 알림을 보낸 뒤 카드를 `FAILED`로 바꾸고 통계 문구로 확정하며, 어댑터는 `stats_publish_failed`를 올립니다. 복구 뒤에 요약을 만들어 주지는 않습니다.
- **여러 인스턴스**: 행 잠금이 없어 릴레이가 같은 행을 함께 읽을 수 있습니다. 한 인스턴스를 전제로 합니다.

---

## 4. 이력 저장

속보 한 건이 `burst_history` 한 행입니다. 스키마와 기록 시점은 README의 [속보 이력 저장](../README.md#속보-이력-저장)에 있고, 여기서는 연결 방식을 적습니다.

- **포트**: `BurstHistoryPort`(`recordProcessing`, `recordSummary`, `findRecent`)와 `BurstTaskOutboxPort`(`saveDetected`, `save`, `findPending`, `removePublished`). 구현은 `adapter.outbound.jpa.BurstHistoryJpaAdapter`, `BurstTaskOutboxJpaAdapter`이고 JPA 엔티티와 Spring Data 리포지토리는 이 패키지 안에서만 보입니다.
- **연결 지점**: `EditBurstDetectionService`가 쿨다운을 얻은 직후 이력과 요약 작업을 함께(`saveDetected`), `BurstSummaryService`가 요약 시작과 결과를 기록합니다. 두 서비스 모두 포트만 압니다.
- **트랜잭션**: 쓰기 한 번이 짧은 트랜잭션 하나입니다. Kafka, Redis, LLM 호출은 JPA 트랜잭션에 참여할 수 없고 LLM 호출이 오래 걸리므로, 요약 시작과 완료는 서로 다른 트랜잭션입니다.
- **실패 격리**: 풀의 연결 대기를 1초로 두어(기본 30초) DB가 죽어도 쓰기 하나가 컨슈머 스레드를 오래 잡지 않습니다. 어댑터가 `DataAccessException`·`TransactionException`을 `TransactionTemplate` 밖에서 잡아 삼키고 지표로만 남깁니다. 예외를 전파하면 감지 단계는 소비된 쿨다운 때문에 속보를 잃고, 요약 단계는 LLM을 다시 부릅니다.
- **키**: 코어가 만든 `burstId`가 `BurstAlert`, `BurstTask`, SSE `burst` 이벤트, 수동 재시도 요청을 따라 이력 행의 `id`까지 이어집니다. `burstId`가 없는 작업(식별자 도입 전 큐 메시지)은 이력 갱신만 건너뜁니다.
- **조회**: `GET /api/bursts?limit=`가 `BurstHistoryQueryUseCase`를 거쳐 최근순으로 돌려줍니다.

---

## 5. 패키지

```text
com.tony.wikibard
├── core                순수 Java (Spring/Kafka/Redis/JPA 의존 없음)
│   ├── model           ArticleEdit, BurstTask, BurstAlert, BurstLevel,
│   │                   BurstHistory, SummaryStatus, SummaryOutcome, BurstSummaryReport,
│   │                   PendingBurstTask, OutboxRelayReport
│   ├── port/in         DetectEditBurstUseCase, BurstSummaryUseCase, BurstHistoryQueryUseCase,
│   │                   RelayBurstTasksUseCase
│   ├── port/out        WindowStateStorePort, WindowObservation, WindowCounts,
│   │                   CooldownPort, BurstNotificationPort, EditBroadcastPort,
│   │                   BurstTaskPublishPort, BurstTaskOutboxPort, BurstHistoryPort,
│   │                   ArticleSummaryPort, ArticleSummaryResult, SummaryUnavailableException
│   └── service         EditBurstDetectionService, BurstSummaryService, BurstTaskRelayService,
│                       BurstHistoryQueryService
├── adapter
│   ├── inbound         바깥 → 코어. 하위 패키지 이름이 입력 기술
│   │   ├── wikimedia   WikimediaSseIngestAdapter, WikimediaChangeDto (외부 JSON을 코어 모델로 번역)
│   │   ├── kafka       WikimediaEditKafkaListener, BurstSummaryKafkaListener, InvalidKafkaPayloadException
│   │   ├── web         SoundscapeController, BurstHistoryController
│   │   └── scheduler   BurstTaskRelayScheduler
│   ├── outbound        코어 → 바깥. 하위 패키지 이름이 쓰는 기술
│   │   ├── redis       RedisWindowStateAdapter, RedisCooldownAdapter
│   │   ├── kafka       KafkaBurstTaskPublishAdapter
│   │   ├── jpa         BurstHistoryJpaAdapter, BurstHistoryEntity, BurstHistoryJpaRepository,
│   │   │               BurstTaskOutboxJpaAdapter, BurstTaskOutboxEntity, BurstTaskOutboxJpaRepository
│   │   ├── sse         SseBurstNotificationAdapter, SseEditBroadcastAdapter
│   │   └── ai          SpringAiSummaryAdapter
│   └── shared          SoundscapeSseBroadcaster, WikibardMeters (어댑터끼리 공유)
└── config              CoreConfig, KafkaConfig, ClockConfig, KafkaErrorHandlingConfig, WikibardMetricsConfig,
                        SchedulingConfig

src/main/resources
├── redis/window_observe.lua, redis/cooldown_acquire.lua
├── db/migration/V1__create_burst_history.sql
└── db/migration/V2__create_burst_task_outbox.sql
```

포트 구현은 `CoreConfig`가 묶습니다. 창 저장은 `RedisWindowStateAdapter`, 쿨다운은 `RedisCooldownAdapter`가 맡습니다. 테스트 소스의 `InMemoryWindowStateAdapter`와 `InMemoryCooldownAdapter`가 같은 포트를 대신합니다.

의존 방향은 `HexagonalArchitectureTest`(ArchUnit)가 지킵니다. 코어는 `java.*`만 참조하고, 어댑터는 `config`를 참조하지 않으며, 인바운드와 아웃바운드 어댑터는 서로 참조하지 않고, 어댑터는 `core.service` 대신 포트만 부릅니다. 같은 방향 안에서도 기술별 패키지(`redis`, `kafka`, `jpa`, `sse`, `wikimedia`, `web`)는 서로 참조하지 않습니다. 둘 이상이 함께 쓰는 값은 `adapter.shared`에 두며, 이 패키지는 인바운드·아웃바운드를 참조하지 않습니다.

```text
GET  /api/stream/events          SoundscapeController
POST /api/stream/burst/retry     SoundscapeController → BurstSummaryUseCase.enqueue
GET  /api/bursts                 BurstHistoryController → BurstHistoryQueryUseCase
```

---

## 6. 크레딧

`src/main/resources/static/sounds/`의 첼레스타, 클라비코드, 현악 스웰은 아래 작품의 음원입니다. 고지문은 같은 디렉터리의 `LICENSE`에 있습니다.

- Listen to Wikipedia (BSD 3-Clause). Copyright (c) 2013, Stephen LaPorte and Mahmoud Hashemi.
- BitListen (MIT). Copyright (c) 2013, Maximillian Laumeister.

코드 라이선스는 루트 `LICENSE`에 있습니다.

---

*jjkim01*
