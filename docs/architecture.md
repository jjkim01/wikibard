# 펠톤 (Pelton) 아키텍처 안내서

> **기본 패키지**: `com.tony.pelton`  
> **기반 기술**: Spring Boot 4.1.2, Java 21, WebFlux, Kafka, Redis, Servlet SSE, Web Audio, Spring AI

---

## 1. 프로젝트 소개

펠톤은 위키미디어 `recentchange` 스트림을 받아, 최근 5분 편집이 몰린 문서를 속보로 판정하는 로컬 관제 시스템입니다.

수집은 WebClient SSE로 하고 Kafka 토픽 `wiki-recentchange`(파티션 3, 복제 1)에 넣습니다. 본문 편집은 브라우저에 `edit` 이벤트로 바로 보내고, 속보 여부는 코어가 Redis ZSET 슬라이딩 윈도우로 판정합니다. 속보로 판정되면 LLM을 기다리지 않고 같은 호출 안에서 통계 문구를 SSE `burst`로 먼저 보낸 다음, 요약 작업을 `wiki-burst-summary`(파티션 1, 복제 1)에 넣습니다. 요약 컨슈머가 그 작업을 한 건씩 처리합니다.

구간별 소요 시간과 큐 대기 시간의 숫자는 이 문서에 적지 않습니다. 실행 중 로그 `[BURST-PERF]`, `[BURST-TASK-QUEUE]`와 루트 README의 측정 절을 봅니다.

---

## 2. 수집과 속보 판정

창의 시각은 이벤트 필드 `timestamp`가 아닙니다. `WikimediaStreamService.process`가 호출된 시점의 `System.currentTimeMillis()`입니다.

### 2.1 1차 필터

`WikimediaKafkaConsumer`가 코어에 넘기기 전에 거릅니다.

- `namespace == 0`
- `type`이 `edit` 또는 `new`
- 위키 식별자가 `wiki`로 끝남
- 코드가 이름으로 제외하는 값은 `wikidatawiki`, `commonswiki`뿐

`wiki`로 끝나지만 위 두 이름이 아닌 식별자(예: `metawiki`)는 이 필터를 통과합니다. 필터를 통과한 편집은 코어 판정과 별도로 `SoundscapeSseBroadcaster.broadcastEdit`로 나갑니다. 봇이면 Level 0, 사람이면 Level 1입니다.

### 2.2 속보 조건

같은 위키의 같은 문서에 대해 아래를 순서대로 봅니다. 하나라도 아니면 알리지 않습니다.

- 최근 5분 편집 3회 이상 (`count >= 3`)
- 최근 5분 고유 편집자 2명 이상. 멤버는 `event.user()`라서 **봇 계정도 고유 편집자 수에 포함**됩니다.
- 사람 편집 1회 이상. `userCount = count - botCount`이고, 0이면 알리지 않습니다. 이 반환은 쿨다운을 잡기 전입니다.
- 같은 키의 쿨다운 5분. 쿨다운은 코어의 `ConcurrentHashMap`이라 프로세스 메모리에만 있습니다.

같은 제목이 최근 5분 안에 서로 다른 위키 2곳 이상이면 접두어는 `[🚨 위키 글로벌 속보]`, 아니면 `[ℹ️ 위키 속보]`입니다. 글로벌 키의 멤버는 위키 코드이고, 제목 문자열이 같아야 묶입니다.

판정이 끝나면 `notificationPort.send(message, stats)`로 통계 카드를 보내고, 이어서 `BurstTask`를 발행합니다. 요약 결과는 이 시점의 `send`에 들어가지 않습니다.

### 2.3 사운드

브라우저 `index.html`의 Howler 설정입니다. 사인파나 합성 악기 이름은 쓰지 않습니다.

| 단계 | 이벤트 | 음원 |
| :--- | :--- | :--- |
| Level 0 | 봇 편집 | `sounds/clav` 저음량 샘플. 재생 간격은 코드 상수 140ms |
| Level 1 | 사람 일반 편집 | `sounds/celesta`. 음은 문서 제목 해시 |
| Level 2 | 단일 언어 속보 `local` | `sounds/swells/swell1.mp3` |
| Level 3 | 글로벌 속보 `global` | `swells/swell2.mp3`, `swells/swell3.mp3` 중 무작위 |

---

## 3. 요약 큐

### 3.1 위키 본문

요약 어댑터는 편집 횟수만큼 diff를 부르지 않습니다. 한 번의 요약 시도에서 MediaWiki API는 최대 2회입니다.

1. `action=query&prop=revisions`로 리비전 목록 1회 (`rvlimit`는 편집 횟수와 50 중 작은 값)
2. 가장 오래된 리비전의 `parentid`와 최신 `revid`가 다르면 `action=compare` 1회

둘이 같거나 식별자가 없으면 compare는 호출하지 않습니다. compare HTML에서는 추가된 줄만 모아 500자로 자릅니다. 삭제 줄은 넣지 않습니다. 가져온 리비전 N개가 곧 최근 5분 편집과 같다는 보장은 없습니다.

### 3.2 토픽과 컨슈머

`wiki-burst-summary`는 파티션 1, 복제 1입니다. `BurstSummaryKafkaConsumer`의 리스너 그룹은 `pelton-burst-summary-group`이고 `concurrency = 1`입니다. 같은 컨슈머 그룹에서 이 파티션을 읽는 스레드는 하나이므로, 그 그룹 안에서는 LLM 호출이 한 건씩 이어집니다.

Kafka 전달은 at-least-once입니다. 리밸런스나 재시작으로 같은 작업이 다시 처리될 수 있습니다. 자바 락으로 동시 호출을 막지는 않습니다.

요약 작업을 메모리 큐 대신 이 토픽에 둡니다. 앱이 재시작해도 **아직 커밋되지 않은** 작업은 다시 처리할 수 있습니다. 아래는 그 문장이 성립하지 않는 경우입니다.

- `spring.kafka.consumer.auto-offset-reset=latest`라서, 그룹에 커밋된 오프셋이 없으면 시작 이후 메시지만 받습니다.
- `WikimediaKafkaConsumer`와 요약 컨슈머는 역직렬화 실패를 로그 후 return합니다. 리스너가 예외를 삼키면 컨테이너가 오프셋을 커밋할 수 있습니다.
- 브로커 토픽 복제는 1입니다.
- `kafkaTemplate.send`가 실패하면 카드를 `FAILED`로 두고 통계 문구를 다시 보냅니다. 그 작업은 큐에 남지 않으며, 브라우저의 수동 재시도로 다시 넣습니다.

컨슈머는 작업을 꺼낸 뒤 `updateStatus(..., "PROCESSING")`을 보내고 `summarizeMeasured`를 호출합니다. 결과가 비거나 예외이면 1초 대기 후 한 번 더 시도합니다. 그래도 실패하면 `task.stats()`로 `updateSummary`합니다. 큐 대기는 `[BURST-TASK-QUEUE] wait=...ms`로, 리비전·diff·LLM 구간은 `[BURST-PERF]`로 남습니다. 합이 5초 이상이면 warn, 아니면 info입니다. 이 문서에는 그 로그의 대표값을 적지 않습니다.

### 3.3 모델

Spring AI OpenAI 스타터를 쓰고, 베이스 URL과 모델은 설정으로 바꿉니다. 기본 모델은 `openai/gpt-oss-120b`이고 `GROQ_AI_MODEL`로 바꿀 수 있습니다. 키는 `GROQ_API_KEY`가 있으면 그것을, 없으면 `NVIDIA_API_KEY`를 씁니다. 키가 없거나 모델 호출이 실패하면 어댑터는 빈 문자열을 돌려 통계 문구로 폴백합니다. 호출 타임아웃 설정은 `spring.ai.openai.timeout=15s`입니다.

### 3.4 카드 상태와 재시도

서버가 SSE로 보내는 상태 값은 `PROCESSING`과 `FAILED`뿐입니다. 이벤트 이름은 `summary_status`입니다. 요약 본문은 `summary` 이벤트의 문구와 `elapsedMs`입니다.

`(AI 대기 중)`, `(AI 분석 중...)`, `(AI 요약 · Xs)`, `(통계 요약)`, `[재시도]`는 브라우저 `index.html`이 정합니다. 수신 문구가 카드에 이미 있는 통계 문구와 같으면 통계 폴백으로 보고 재시도 버튼을 붙입니다.

`POST /api/stream/burst/retry`는 JSON `wiki`, `title`, `editCount`, `stats`로 `BurstTask`를 다시 발행합니다. 인증이나 속도 제한은 없습니다.

### 3.5 종료

`server.shutdown=graceful`이고 `spring.lifecycle.timeout-per-shutdown-phase=15s`입니다. `SoundscapeSseBroadcaster.closeAll`은 `@PreDestroy`에서 등록된 `SseEmitter`를 `complete()`한 뒤 목록을 비웁니다. 장기 SSE가 종료 단계를 붙잡지 않게 하려는 처리이며, 종료에 걸리는 시간을 측정해 둔 값은 없습니다.

---

## 4. 구조

```text
WikimediaSseAdapter (WebClient)
        │
        ▼
wiki-recentchange (파티션 3, 복제 1)
        │
        ▼
WikimediaKafkaConsumer
        ├─ edit ─► SoundscapeSseBroadcaster     Level 0 / Level 1
        └─ process
                WikimediaStreamService          local / global 판정만
                    ├─ RedisWindowStateAdapter
                    ├─ ConsoleNotificationAdapter ─ burst ─► SoundscapeSseBroadcaster
                    └─ KafkaBurstTaskPublishAdapter
                            │
                            ▼
                    wiki-burst-summary (파티션 1, 복제 1)
                            │
                            ▼
                    BurstSummaryKafkaConsumer (concurrency=1)
                            ├─ SpringAiSummaryAdapter (리비전 + compare, ChatClient)
                            └─ updateStatus / updateSummary ─► SoundscapeSseBroadcaster

GET  /api/stream/events          SoundscapeController
POST /api/stream/burst/retry     SoundscapeController → BurstTaskPublishPort
```

코어는 Spring, Kafka, Redis에 의존하지 않습니다. 포트 구현은 `CoreConfig`가 묶습니다. 창 저장의 기본 빈은 `@Primary`인 `RedisWindowStateAdapter`이고, `InMemoryWindowStateAdapter`는 테스트에서 같은 포트를 대체합니다.

---

## 5. 패키지

```text
com.tony.pelton
├── core
│   ├── model           WikimediaChangeEvent, BurstTask
│   │                   GitHubRepository (현재 미사용)
│   ├── port/in         WikimediaStreamUseCase
│   │                   GitHubTrendUseCase (현재 미사용)
│   ├── port/out        WindowStateStorePort, NotificationPort,
│   │                   BurstTaskPublishPort, ArticleSummaryPort, ArticleSummaryResult
│   │                   EventPublishPort (현재 미사용)
│   └── service         WikimediaStreamService
├── adapter
│   ├── inbound         WikimediaSseAdapter, WikimediaKafkaConsumer, BurstSummaryKafkaConsumer
│   │   ├── dto         WikimediaChangeDto
│   │   └── web         SoundscapeController
│   └── outbound        RedisWindowStateAdapter, InMemoryWindowStateAdapter,
│                       ConsoleNotificationAdapter, KafkaBurstTaskPublishAdapter
│       ├── ai          SpringAiSummaryAdapter
│       └── sse         SoundscapeSseBroadcaster
└── config              CoreConfig, KafkaConfig
```

미사용으로 표시한 타입은 소스에 남아 있습니다. 이 문서 작업에서 파일을 지우지 않습니다.

---

## 6. 크레딧

`src/main/resources/static/sounds/`의 첼레스타, 클라비코드, 현악 스웰은 아래 음원입니다. 고지문은 같은 디렉터리의 `LICENSE`에 있습니다.

- Listen to Wikipedia (BSD 3-Clause). Copyright (c) 2013, Stephen LaPorte and Mahmoud Hashemi.
- BitListen (MIT). Copyright (c) 2013, Maximillian Laumeister.

코드 라이선스는 루트 `LICENSE`를 봅니다.

---
*작성자: jjkim01*
