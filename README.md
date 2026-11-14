# Pelton

전 세계 위키백과 편집 스트림을 소리로 듣고, 편집이 몰리는 문서를 속보로 잡아 두 줄로 요약하는 로컬 관제 시스템입니다.

Wikimedia EventStreams의 `recentchange`를 Kafka로 완충한 뒤, Redis ZSET 5분 창으로 속보를 판정합니다. 통계 카드는 SSE로 바로 보내고, 요약은 단일 파티션 Kafka 큐에서 한 건씩 처리합니다. 요약은 MediaWiki 리비전 목록과 누적 compare(호출 2회)를 모아 Groq OpenAI 호환 API(기본 모델 `openai/gpt-oss-120b`)로 만듭니다.

![대시보드 실행 화면](docs/images/dashboard.png)

<!-- 실측 후 기입: 로컬에서 캡처한 화면을 docs/images/dashboard.png 에 두세요. 왼쪽은 실시간 편집 피드와 캔버스, 오른쪽은 속보 카드가 보이게 찍습니다. API 키나 터미널 비밀값이 들어가지 않게 합니다. -->

![속보 카드가 요약으로 갱신되는 모습](docs/images/burst-summary.gif)

<!-- 실측 후 기입: (AI 대기 중) → (AI 분석 중...) → (AI 요약 · Xs) 또는 (통계 요약) 변화가 보이게 10~20초 GIF를 녹화합니다. 사운드스케이프는 소리가 핵심이라, 가능하면 소리 있는 짧은 영상을 아래에 링크하세요. -->

<!-- 실측 후 기입: 소리 포함 영상 링크 -->

## 아키텍처

```mermaid
flowchart TD
    WM[Wikimedia EventStreams<br/>recentchange SSE] -->|WebClient SSE| SSEIN[WikimediaSseAdapter]
    SSEIN -->|key = wiki:title| T1[(Kafka<br/>wiki-recentchange<br/>P=3)]
    T1 --> KC[WikimediaKafkaConsumer<br/>본문 ns=0, edit/new 필터]
    KC -->|edit 이벤트| BC[SoundscapeSseBroadcaster]
    KC --> CORE[WikimediaStreamService<br/>순수 Java 코어]
    CORE <-->|WindowStateStorePort| REDIS[(Redis ZSET<br/>RedisWindowStateAdapter)]
    CORE -->|NotificationPort.send| NOTI[ConsoleNotificationAdapter]
    NOTI -->|burst 이벤트| BC
    CORE -->|BurstTaskPublishPort| PUB[KafkaBurstTaskPublishAdapter]
    PUB -->|key = wiki:title| T2[(Kafka<br/>wiki-burst-summary<br/>P=1)]
    T2 --> BSC[BurstSummaryKafkaConsumer<br/>concurrency=1, 실패 시 1회 재시도 후 통계 폴백]
    BSC -->|ArticleSummaryPort| AI[SpringAiSummaryAdapter]
    AI -->|revisions + compare| MW[MediaWiki API]
    AI -->|ChatClient| LLM[Groq OpenAI 호환 API]
    BSC -->|summary_status / summary| NOTI
    BC -->|GET /api/stream/events| UI[static/index.html<br/>Howler + 로컬 샘플 4단계]
    UI -->|POST /api/stream/burst/retry| CTRL[SoundscapeController]
    CTRL -->|BurstTaskPublishPort| PUB
```

```text
com.tony.pelton
├── core                  # 순수 Java (Spring/Kafka/Redis 의존 없음)
│   ├── model             # WikimediaChangeEvent, BurstTask
│   ├── port/in           # WikimediaStreamUseCase
│   ├── port/out          # WindowStateStorePort, NotificationPort, BurstTaskPublishPort, ArticleSummaryPort
│   └── service           # WikimediaStreamService (속보 판정)
├── adapter
│   ├── inbound           # WikimediaSseAdapter, WikimediaKafkaConsumer, BurstSummaryKafkaConsumer, dto/
│   │   └── web           # SoundscapeController
│   └── outbound          # RedisWindowStateAdapter(@Primary), InMemoryWindowStateAdapter, ConsoleNotificationAdapter, KafkaBurstTaskPublishAdapter
│       ├── ai            # SpringAiSummaryAdapter
│       └── sse           # SoundscapeSseBroadcaster
└── config                # CoreConfig, KafkaConfig
```

## 속보 판정 규칙

`WikimediaStreamService`가 이벤트 하나를 받을 때마다 아래를 차례로 확인합니다. 창의 시각은 이벤트에 적힌 편집 시각이 아니라, 컨슈머가 처리한 시각(`System.currentTimeMillis()`)입니다.

1. 같은 위키, 같은 문서의 최근 5분 편집이 3회 이상
2. 그 문서의 최근 5분 고유 편집자가 2명 이상 (**봇 계정도 편집자 수에 포함**)
3. 사람 편집이 1회 이상 (전체 편집 수 − 봇 편집 수 ≥ 1)
4. 같은 문서는 알림 후 5분 동안 다시 알리지 않음 (쿨다운, 프로세스 메모리)
5. 같은 제목이 최근 5분 안에 서로 다른 위키 2곳 이상에서 편집되었으면 글로벌 속보, 아니면 단일 언어 속보

코어에 들어오기 전 `WikimediaKafkaConsumer`가 본문(namespace 0)의 `edit`/`new`만 남기고, 식별자가 `wiki`로 끝나지 않는 경우와 `wikidatawiki`, `commonswiki`를 버립니다.

## 4단계 사운드

브라우저(`index.html`)가 SSE 이벤트 종류에 따라 Hatnote 계열 샘플을 재생합니다.

| 단계 | 이벤트 | 실제 음원 |
| :--- | :--- | :--- |
| Level 0 | 봇 편집 (`bot == true`) | `sounds/clav` 저음량 샘플 (140ms 간격 제한) |
| Level 1 | 사람 일반 편집 | `sounds/celesta`, 문서 제목으로 음을 고름 |
| Level 2 | 단일 언어 속보 (`local`) | `sounds/swells/swell1.mp3` |
| Level 3 | 글로벌 속보 (`global`) | `swell2.mp3` 또는 `swell3.mp3` 중 무작위 |

## 기술 스택

| 영역 | 사용 기술 |
| :--- | :--- |
| 언어/런타임 | Java 21 (Gradle toolchain) |
| 프레임워크 | Spring Boot 4.1.2 (`spring-boot-starter-web` + `webflux`), Spring AI 2.0.1 (`spring-ai-starter-model-openai`) |
| 메시징 | Apache Kafka 3.8.0 (KRaft 단일 노드, `docker-compose.yml`), Spring for Apache Kafka |
| 상태 저장 | Redis 7 (ZSET 슬라이딩 윈도우, `StringRedisTemplate`) |
| 수집 | Spring WebClient SSE + Reactor `Retry.backoff` 재연결 |
| 브라우저 전송 | Servlet `SseEmitter` |
| LLM | Groq OpenAI 호환 API, 기본 모델 `openai/gpt-oss-120b` (`GROQ_AI_MODEL`로 변경 가능) |
| 프론트엔드 | 정적 `index.html`, HTML5 Canvas, Howler.js(Web Audio) |
| 빌드 | Gradle Wrapper |

모델 교체 경위와 당시 로컬 측정은 아래 [모델 전환 경위](#모델-전환-경위-당시-측정)에 적었습니다. 현재 Groq 환경의 구간별 평균은 [측정](#측정) 표에 따로 채웁니다.

## 로컬 실행

필요한 것: JDK 21, Docker. LLM 키는 선택입니다.

```bash
# 1) Redis와 Kafka 띄우기 (docker-compose.yml: redis:7-alpine 6379, apache/kafka:3.8.0 9092)
docker compose up -d

# 2) LLM 키 (값은 커밋하지 마세요. 없으면 AI 요약 없이 통계 문구로 동작합니다)
export GROQ_API_KEY=...

# 3) 애플리케이션 실행
./gradlew bootRun

# 4) 브라우저에서 http://localhost:8080 을 열고, 소리를 들으려면 화면을 한 번 클릭하세요
```

- 토픽 `wiki-recentchange`(파티션 3)와 `wiki-burst-summary`(파티션 1)는 `KafkaConfig`의 `NewTopic` 빈으로 앱 시작 시 만들어집니다.
- 테스트: `./gradlew test`. `PeltonApplicationTests`는 `@SpringBootTest`라 Kafka·Redis가 떠 있어야 통과하기 쉽습니다. <!-- 실측 후 기입: 로컬 테스트 결과 -->
- 로그: `logs/pelton.log` (일 단위·10MB 롤링, 7일 보관)

## 환경 변수

값은 적지 않습니다. 이름만 적습니다.

| 이름 | 용도 | 필수 |
| :--- | :--- | :--- |
| `GROQ_API_KEY` | LLM API 키 (`spring.ai.openai.api-key`) | 선택. 없으면 AI 요약을 건너뛰고 통계 문구로 폴백 |
| `NVIDIA_API_KEY` | `GROQ_API_KEY`가 없을 때 쓰는 이전 설정 잔여 키 | 선택 |
| `GROQ_BASE_URL` | OpenAI 호환 엔드포인트 (기본 Groq) | 선택 |
| `GROQ_AI_MODEL` | 요약 모델 이름 (기본 `openai/gpt-oss-120b`) | 선택 |

Kafka 주소(`localhost:9092`)는 `application.properties`에 있고, Redis는 Spring Boot 기본값(`localhost:6379`)을 씁니다. HTTP 포트는 설정이 없어 스프링 기본값 8080입니다.

## 설계 결정과 트레이드오프

### 1. LLM 동시성 제어를 단일 파티션 Kafka 큐로

속보 카드는 판정 즉시 보내고, 무거운 요약만 `wiki-burst-summary`(파티션 1)에 넣습니다. `BurstSummaryKafkaConsumer`가 `concurrency = 1`로 한 건씩 처리합니다. 처음에는 `ThreadPoolTaskExecutor` 병렬 워커를 썼다가(2026-11-12) 같은 날 이 구조로 바꿨습니다.

- **얻은 것**: 같은 consumer group 안에서는 LLM을 동시에 부르는 곳이 하나뿐입니다. 작업이 메모리가 아니라 브로커에 남아서, 앱이 재시작해도 **커밋되지 않은** 작업은 다시 받을 수 있습니다.
- **한계**: 처리량은 LLM 한 건의 지연에 묶입니다. `Thread.sleep(1s)` 재시도는 컨슈머 스레드를 막습니다. 「유실률 0%」는 성립하지 않습니다. `auto-offset-reset=latest`이고, 리스너가 예외를 삼키고 반환하면 오프셋은 커밋되며, 발행 실패는 수동 재시도에 맡깁니다. 브로커도 복제 1입니다.

### 2. 슬라이딩 윈도우를 Redis ZSET으로

문서별 키에 score=처리 시각(ms), member=이벤트 ID로 `ZADD`합니다. 조회 때 5분보다 오래된 항목을 지우고 `ZCOUNT`로 셉니다. 키 TTL은 10분입니다. 고유 편집자·봇 편집·글로벌 판정도 같은 방식으로 별도 키를 씁니다.

- **얻은 것**: 경계에서 끊기지 않는 5분 창. 앱을 재시작해도 윈도우 상태는 남습니다.
- **한계**: 쿨다운은 Redis가 아니라 코어의 `ConcurrentHashMap`이라 재시작하면 사라지고, 인스턴스 사이에 공유되지 않습니다. 창은 편집 시각이 아니라 처리 시각 기준이라, Kafka lag가 한 번에 풀리면 흩어진 편집이 5분 안에 몰린 것처럼 보일 수 있습니다.

### 3. 헥사고날 코어

판정 규칙은 포트에만 의존하고, 빈 조립은 `CoreConfig`에서만 합니다. Redis 대신 `InMemoryWindowStateAdapter`를 끼워 Spring 없이 단위 테스트를 돌립니다. LLM 공급자를 다섯 번 바꾸는 동안 코어는 바뀌지 않았습니다. 다만 코어가 `System.currentTimeMillis()`를 직접 부르므로, 시간 만료 테스트는 까다롭습니다.

### 4. 브라우저 전송은 SSE

서버→브라우저 단방향 푸시라 `SseEmitter`와 `EventSource`를 씁니다. 브라우저→서버는 재시도 버튼 하나라 `POST /api/stream/burst/retry`로 충분합니다. 서버는 `summary_status`로 `PROCESSING`/`FAILED`만 보내고, `(AI 대기 중)`·`(AI 요약)`·`(통계 요약)` 표시는 브라우저가 정합니다. 재연결 사이에 놓친 이벤트는 다시 받지 않습니다(`Last-Event-ID` 미사용). 종료 시 `@PreDestroy`에서 Emitter를 `complete()` 합니다.

### 5. 누적 diff는 리비전 조회 + compare

N번 diff를 부르지 않습니다. `action=query&prop=revisions`로 최근 리비전 N개(최대 50)를 받은 뒤, 가장 오래된 리비전의 `parentid`부터 최신 `revid`까지 `action=compare`를 한 번 부릅니다. MediaWiki 호출은 편집 수와 상관없이 2회로 고정됩니다. 추가된 줄만 평문으로 바꿔 500자로 자릅니다. 삭제된 내용은 요약에 들어가지 않고, 「최근 N개 리비전」이 꼭 「최근 5분」과 같지는 않습니다.

## 모델 전환 경위 (당시 측정)

2026-11-11~12에 기본 모델을 Llama → `mistral-large-4` → `z-ai/glm-5.3-flash` → `deepseek-v4.1-flash` → Groq `openai/gpt-oss-120b`로 다섯 번 바꿨습니다. 코어 판정 로직은 그대로 두고, `ArticleSummaryPort` 구현과 설정만 교체했습니다.

NVIDIA NIM을 쓰던 당시, 요약이 수십 초까지 늘어지는 병목을 로컬 로그로 확인했습니다.

> 출처: 2026-11-12, NVIDIA NIM 환경, 로컬 로그 6건, 로그는 저장소 미포함 (`logs/`는 gitignore).

- 큐 대기: 1–2ms (평균 1.8ms, 6건)
- 위키 조회: 0.69–1.43s (평균 약 1.1s)
- NVIDIA NIM 추론: 31.7–60.0s
- OkHttp 기본 타임아웃 60초로 보인 기록: 60004ms, 60006ms

Groq로 전환한 뒤, 위키 API와 LLM을 합친 체감은 **2초 전후**였습니다. 이는 재진님의 주관적 로컬 체감이며, 위키 API+LLM 합산·통계 미측정입니다. 이 절의 NIM 당시 숫자는 아래 현재 성능 표에 옮기지 않습니다.

## 측정

이 표는 **현재 Groq 환경**의 성능입니다.

> 출처: 2026-11-14 16:03–16:16 KST, 로컬 macOS, Java 21.0.4, Groq `openai/gpt-oss-120b`, 속보 요약 n=6, 로그는 저장소 미포함 (`logs/`는 gitignore). n=6은 p95를 내기엔 작아서 중앙값과 범위만 적습니다.

- `[BURST-TASK-QUEUE] wait=...ms`: 속보 판정부터 요약 컨슈머가 작업을 꺼낼 때까지의 큐 대기
- `[BURST-PERF] total=...ms [revisions=..., diff=..., llm=...]`: 요약 시도 1회의 구간별 시간

| 항목 | 중앙값 | 범위 | 로그 |
| :--- | :--- | :--- | :--- |
| 요약 1회 합계 (`total`) | 2.44s | 1.81–3.18s | `BURST-PERF` |
| 위키 리비전 조회 (`revisions`) | 0.78s | 0.60–0.95s | `BURST-PERF` |
| 위키 누적 diff (`diff`) | 0.39s | 0.33–0.61s | `BURST-PERF` |
| LLM (Groq) (`llm`) | 1.36s | 0.78–1.90s | `BURST-PERF` |
| 큐 대기 (`wait`) | 10.5ms | 7–49ms | `BURST-TASK-QUEUE` |
| AI 요약 성공 / 통계 폴백 | (미측정) | | 화면 뱃지 |

MediaWiki 호출 두 번(리비전 조회 + compare)의 중앙값 합은 약 1.2s로, LLM(약 1.4s)과 비슷한 비중입니다. 다음 최적화는 LLM뿐 아니라 위키 API도 포함합니다.

카드의 `(AI 요약 · Xs)`는 성공한 시도 1회의 시간입니다. 큐 대기, 실패한 첫 시도, 재시도 전 1초는 들어가지 않습니다.

## 알려진 한계

- **처리 보장**: 두 Kafka 리스너 모두 예외를 삼키고 로그만 남기므로, 실패한 메시지도 오프셋은 커밋될 수 있습니다. `auto-offset-reset=latest`입니다. 원천 Wikimedia SSE 재연결은 `Last-Event-ID`를 쓰지 않아, 끊긴 동안의 이벤트는 받지 못합니다.
- **시간 기준**: 판정은 편집 시각(`WikimediaChangeEvent.timestamp`)이 아니라 처리 시각을 씁니다.
- **고유 편집자**: 봇 계정도 사람 수에 포함됩니다. 봇 여러 계정과 사람 1회만으로도 속보가 날 수 있습니다.
- **쿨다운**: 메모리에만 있어 재시작하거나 인스턴스가 여럿이면 중복 알림이 날 수 있습니다.
- **카드 매칭 (추정, 재현 미확인)**: 버스트 제목을 메시지 문자열의 쉼표 앞까지로 읽고, 브라우저는 제목만으로 카드를 찾다 못 찾으면 맨 위 카드를 고릅니다. 제목에 쉼표가 있거나 같은 제목이 다른 위키에 있으면 요약이 엉뚱한 카드에 붙을 수 있습니다.
- **위키 필터**: `wiki`로 끝나는 식별자 중 `metawiki` 같은 비백과도, `wikidatawiki`/`commonswiki`가 아니면 통과합니다.
- **글로벌 판정**: 언어판마다 제목이 다르면(예: 번역된 표기) 같은 주제로 묶이지 않습니다.
- **수동 재시도 API**: 인증·검증·속도 제한이 없는 로컬 데모용입니다.
- **프론트**: Howler를 cdnjs에서 로드하고 `integrity`가 없습니다. SSE `JSON.parse`에 try-catch가 없습니다.
- **미사용 코드**: `GitHubRepository`, `GitHubTrendUseCase`, `EventPublishPort`는 초기 구상의 흔적이고 지금은 쓰지 않습니다.
- **CI 없음**: `.github`가 없습니다.
- **원천 SSE 디코딩 (수정 예정)**: `WikimediaChangeDto.bot`이 원시 `boolean`이라, recentchange JSON에 `bot: null`이 오면 Jackson이 `FAIL_ON_NULL_FOR_PRIMITIVES`로 실패합니다. `WikimediaSseAdapter`는 `bodyToFlux(ServerSentEvent<WikimediaChangeDto>)`에서 디코딩하므로, 한 건의 불량 이벤트가 Flux를 에러로 끝내고 `retryWhen`이 스트림 전체를 재연결합니다(`Last-Event-ID` 없음). 2026-11-14 16:15:30 KST 로컬 로그에서 `DecodingException`을 확인했습니다.

## 크레딧과 라이선스

사운드스케이프의 첼레스타, 클라비코드, 현악 스웰 샘플(`src/main/resources/static/sounds/`)은 아래 작품의 음원을 사용합니다. 고지문은 `src/main/resources/static/sounds/LICENSE`에 있습니다.

- [Listen to Wikipedia](https://github.com/hatnote/listen-to-wikipedia) (BSD 3-Clause). Copyright (c) 2013, Stephen LaPorte and Mahmoud Hashemi.
- [BitListen](https://github.com/MaxLaumeister/Listen-To-Bitcoin) (MIT). Copyright (c) 2013, Maximillian Laumeister.

편집 데이터는 [Wikimedia EventStreams](https://stream.wikimedia.org/)와 MediaWiki Action API를 사용합니다.

코드는 MIT, `sounds/` 음원은 원저작자 라이선스(BSD-3, MIT)입니다. 코드 라이선스 전문은 루트 `LICENSE`에 있습니다.
