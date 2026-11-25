# Wikibard

전 세계 위키백과 편집 스트림에서 편집이 몰리는 문서를 실시간으로 잡아, 소리와 두 줄 요약으로 알려 주고 PostgreSQL에 이력으로 남기는 Kafka·Redis·Spring AI 스트리밍 시스템입니다.

[아키텍처 상세](docs/architecture.md) · [설계 결정](#설계-결정과-트레이드오프) · [트러블슈팅](#트러블슈팅) · [측정](#측정) · [테스트](#테스트)

<details>
<summary>목차</summary>

- [이 프로젝트로 보여주려는 것](#이-프로젝트로-보여주려는-것)
- [동작 흐름](#동작-흐름)
- [빠른 시작](#빠른-시작)
- [아키텍처](#아키텍처)
- [모듈별 책임](#모듈별-책임)
- [속보 이력 저장](#속보-이력-저장)
- [속보 판정 규칙](#속보-판정-규칙)
- [설계 결정과 트레이드오프](#설계-결정과-트레이드오프)
- [트러블슈팅](#트러블슈팅)
- [측정](#측정)
- [테스트](#테스트)
- [한계와 다음 단계](#한계와-다음-단계)
- [참고](#참고)
- [크레딧과 라이선스](#크레딧과-라이선스)

</details>

## 이 프로젝트로 보여주려는 것

- **포트·어댑터로 나눈 Spring 애플리케이션**: 속보 판정 코어는 Spring, Kafka, Redis에 의존하지 않는 순수 Java이고, 빈 조립은 `CoreConfig` 한 곳에서 합니다. 윈도우와 쿨다운도 포트 뒤에 두어, 판정 규칙은 인메모리 구현으로 단위 테스트하고 Redis 구현은 Testcontainers에서 같은 이벤트 시퀀스의 결과를 비교합니다. 의존 방향(코어는 프레임워크와 어댑터를 모르고, 인바운드와 아웃바운드 어댑터는 서로 모른다)은 ArchUnit 테스트로 검증합니다.
- **Kafka 파티셔닝과 실패 처리**: 편집 이벤트를 `wiki:title` 키로 파티셔닝하고, LLM 요약은 단일 파티션 큐에서 한 건씩 처리합니다. 실패는 `DefaultErrorHandler`가 제한된 횟수만 재시도한 뒤 `.DLT` 토픽에 남기고, 역직렬화·검증 오류는 재시도 없이 바로 보냅니다.
- **이력 저장과 실패 격리**: 속보 한 건의 감지부터 요약 결과까지를 PostgreSQL(Spring Data JPA + Flyway)에 남깁니다. 쓰기는 호출마다 짧은 트랜잭션 하나이고, 실패해도 실시간 흐름을 막지 않도록 삼킨 뒤 지표로만 셉니다.
- **Redis 원자 연산**: 5분 슬라이딩 윈도우의 기록·정리·카운트를 Lua 스크립트 하나로 실행하고, 쿨다운은 `SET NX PX`로 인스턴스 사이에 공유합니다.
- **끊기는 외부 스트림 다루기**: 서버가 약 15분마다 끊는 Wikimedia SSE(출처: wikitech EventStreams 문서)를 `Last-Event-ID`로 이어 받고, 연속 실패만 세는 백오프로 재연결합니다.
- **측정으로 원인을 좁히는 개발**: 구간별 지연을 로그로 나눠 재서 60초 타임아웃의 원인을 LLM 추론 구간으로 좁혔습니다. 공급자를 바꾼 뒤 다시 재서, 이제는 위키 API 호출이 LLM과 비슷한 비중이라는 것을 확인했습니다. 요약 결과, 재시도·DLT, 수집량은 Micrometer 지표로 `/actuator/metrics`에 노출합니다.

| 지표 | 값 | 조건 |
| :--- | :--- | :--- |
| 요약 1회 합계 | 중앙값 2.23s (1.69–3.18s) | 2026-11-14 16:03–17:58 KST, 로컬 macOS, Groq `openai/gpt-oss-120b`, n=38 |
| LLM 구간 | 31.7–60.0s → 중앙값 1.12s | NVIDIA NIM(2026-11-12, n=6) → Groq(2026-11-14, n=38) |
| 요약 큐 대기 | 중앙값 9ms (3–49ms) | 2026-11-14, 로컬 macOS, n=40 |
| 이벤트당 Redis 왕복 | 8 → 1 (속보 아닌 사람 편집), 14 → 2 (속보를 여는 편집) | `RedisRoundTripIT`, 템플릿 명령 호출 수, 2026-11-14 |

지연 수치는 로컬 실행 로그에서 뽑았습니다. Redis 왕복은 위 표의 테스트에서 센 템플릿 호출 수입니다. 로그 파일은 저장소에 넣지 않았습니다(`logs/`는 gitignore).

## 동작 흐름

1. Wikimedia EventStreams의 `recentchange`를 WebClient SSE로 받아 Kafka `wiki-recentchange`(파티션 3)에 넣습니다.
2. 리스너가 본문 편집만 걸러 브라우저로 바로 보냅니다. 브라우저는 봇 편집과 사람 편집에 다른 소리를 냅니다.
3. 판정 코어가 Redis 5분 창으로 속보를 판정합니다. 속보이면 PostgreSQL `burst_history`의 요약 대기 행과 요약 작업 행(`burst_task_outbox`)을 한 트랜잭션으로 저장한 뒤, LLM을 기다리지 않고 통계 카드를 SSE로 보냅니다.
4. 릴레이가 1초마다 아웃박스의 요약 작업을 Kafka `wiki-burst-summary`(파티션 1)로 내보내고 행을 지웁니다. 단일 컨슈머가 MediaWiki API(최대 2회)로 변경 내용을 모으고, Spring AI로 두 줄 요약을 만들어 카드를 갱신합니다.
5. 요약을 시작하고 끝낼 때마다 같은 이력 행을 갱신합니다. `GET /api/bursts`로 최근 이력을 봅니다.

수집 연결이 끊기면 재연결 대기는 `transientErrors(true)`로 연속 실패만 셉니다. Wikimedia는 서버에서 약 15분마다 연결을 끊고(출처: wikitech EventStreams 문서), 다시 붙을 때는 `Last-Event-ID`로 이어 받습니다.

서버가 남기는 로그(콘솔과 `logs/wikibard.log` 모두)와 카드 문구의 형식은 다음과 같습니다(코드 기준, 값은 실행마다 다릅니다).

```text
[BURST-TASK-QUEUE] wait={큐 대기 ms}ms title={문서 제목}
[BURST-PERF] total={합계 ms}ms [revisions={리비전 조회 ms}, diff={누적 diff ms}, llm={LLM ms}]
[BURST] [ℹ️ 위키 속보] 문서={제목}, 위키={위키 코드}, 최근 5분 편집={n}회 (사람 {n}회, 봇 {n}회, 고유 편집자 {n}명, 참여 언어 {n}개), 마지막 편집자={사용자}, 링크={URL}
```

## 빠른 시작

필요한 것: JDK 21, Docker. LLM 키는 선택입니다.

```bash
# 1) 이력 DB 비밀번호를 정하고 Redis, Kafka, PostgreSQL을 띄웁니다
#    (docker-compose.yml: redis:7-alpine 6379, apache/kafka:3.8.0 9092, postgres:16-alpine 5432)
export WIKIBARD_DB_PASSWORD=...
docker compose up -d

# 2) LLM 키(선택). 키가 없으면 AI 요약 없이 통계 문구로 동작합니다. 키 값은 커밋하지 않습니다.
export GROQ_API_KEY=...

# 3) 애플리케이션을 실행합니다
./gradlew bootRun

# 4) 브라우저에서 http://localhost:8080 을 엽니다. 소리는 화면을 한 번 클릭한 뒤에 재생됩니다.
```

- 토픽 `wiki-recentchange`(파티션 3)와 `wiki-burst-summary`(파티션 1), 각각의 DLT(`.DLT`, 원본과 같은 파티션 수)는 `KafkaConfig`의 `NewTopic` 빈으로 앱 시작 시 만들어집니다.
- 로그는 `logs/wikibard.log`에 남깁니다(일 단위·10MB 롤링, 7일 보관). 테스트는 이 파일에 쓰지 않습니다.
- 실행 중 지표는 `http://localhost:8080/actuator/metrics`에서 봅니다(노출 범위: `health`, `metrics`).
- 같은 셸에서 `WIKIBARD_DB_PASSWORD`를 내보낸 채 실행해야 앱이 DB에 접속합니다. 스키마는 시작할 때 Flyway가 적용합니다.
- 이력 확인: `curl -s 'localhost:8080/api/bursts?limit=5'`
- Wikimedia 수집은 `wikibard.ingest.wikimedia.enabled=false`로 끌 수 있습니다(통합 테스트에서 사용합니다).

## 아키텍처

```mermaid
flowchart LR
  subgraph Ingest[수집]
    WM[Wikimedia EventStreams SSE] --> SSE[WikimediaSseIngestAdapter]
    SSE -->|key=wiki:title| T1[(Kafka wiki-recentchange P=3)]
  end
  subgraph Detect[판정 - 순수 Java 코어]
    T1 --> KC[WikimediaEditKafkaListener 필터]
    KC --> CORE[EditBurstDetectionService]
    CORE <--> R[(Redis ZSET 5분 창)]
  end
  subgraph Summarize[요약]
    CORE -->|saveDetected| OB[(PostgreSQL burst_task_outbox)]
    OB --> RL[BurstTaskRelayScheduler 1초 주기]
    RL -->|BurstTask| T2[(Kafka wiki-burst-summary P=1)]
    T2 --> BSC[BurstSummaryKafkaListener concurrency=1]
    BSC --> MW[MediaWiki API 최대 2회]
    BSC --> LLM[Spring AI ChatClient → Groq]
    BSC -.->|재시도 소진| DLT["wiki-burst-summary.DLT"]
  end
  subgraph Record[이력]
    CORE -->|saveDetected| PG[(PostgreSQL burst_history)]
    BSC -->|recordProcessing, recordSummary| PG
    API[GET /api/bursts] --> PG
  end
  subgraph Deliver[전달]
    KC -->|edit| BR[SseEmitter]
    CORE -->|burst 통계 카드| BR
    BSC -->|summary| BR
    BR --> UI[브라우저 소리 + 카드]
  end
```

어댑터별 연결, 재시도 경로, 패키지 구조는 [docs/architecture.md](docs/architecture.md)에 정리했습니다.

## 모듈별 책임

| 패키지 | 책임 | 의존해도 되는 것 |
| :--- | :--- | :--- |
| `core.model` | 편집 이벤트, 속보 알림·작업, 속보 이력과 그 상태 열거형 | `java.*` |
| `core.port.in` | 코어가 제공하는 유스케이스: 편집 처리, 요약 큐잉·처리·폴백, 아웃박스 릴레이, 이력 조회 | 코어 |
| `core.port.out` | 코어가 필요로 하는 것: 윈도우 저장, 쿨다운, 알림, 편집 전달, 요약 모델, 요약 큐, 아웃박스, 이력 저장 | 코어 |
| `core.service` | 속보 판정 규칙(`EditBurstDetectionService`), 요약 흐름(`BurstSummaryService`), 아웃박스 릴레이(`BurstTaskRelayService`), 이력 조회 | 코어 |
| `adapter.inbound.wikimedia` | Wikimedia SSE 수집과 JSON 형식(`WikimediaChangeDto`)을 코어 모델로 번역 | 코어의 `model` |
| `adapter.inbound.kafka` | Kafka 토픽 리스너 두 개(편집 필터, 요약 소비) | 코어의 `port.in`·`model` |
| `adapter.inbound.web` | HTTP 컨트롤러(SSE 구독, 수동 재시도, 이력 조회) | 코어의 `port.in`·`model` |
| `adapter.inbound.scheduler` | 1초마다 아웃박스 릴레이를 부르고 결과를 지표로 남김(`BurstTaskRelayScheduler`) | 코어의 `port.in`·`model` |
| `adapter.outbound.redis` | 5분 윈도우(`RedisWindowStateAdapter`)와 쿨다운(`RedisCooldownAdapter`) | 코어의 `port.out`·`model` |
| `adapter.outbound.kafka` | 요약 작업 발행(`KafkaBurstTaskPublishAdapter`) | 코어의 `port.out`·`model` |
| `adapter.outbound.jpa` | PostgreSQL 이력 저장과 아웃박스(`BurstTaskOutboxJpaAdapter`) | 코어의 `port.out`·`model` |
| `adapter.outbound.sse` | 브라우저로 속보·편집 푸시 | 코어의 `port.out`·`model` |
| `adapter.outbound.ai` | Spring AI(Groq) 요약 | 코어의 `port.out`·`model` |
| `adapter.shared` | 어댑터끼리 함께 쓰는 값 두 가지: 화면 SSE 연결 목록, Micrometer 지표 이름. Kafka 토픽 이름은 `application.properties`(`wikibard.kafka.topic.*`)에서 읽습니다. | 코어 모델 |
| `config` | 빈 조립(`CoreConfig`), Kafka 토픽·에러 핸들러, 시계, 지표 등록 | 전부 |

규칙은 `HexagonalArchitectureTest`가 검증합니다.

- 코어는 코어 자신과 `java.*`만 참조합니다.
- 어댑터는 `config`를 참조하지 않습니다.
- 인바운드 어댑터와 아웃바운드 어댑터는 서로 참조하지 않습니다.
- 어댑터는 `core.service` 구현 대신 포트만 부릅니다.
- `adapter.shared`는 인바운드와 아웃바운드 어댑터를 참조하지 않습니다.
- 아웃바운드 기술 패키지(`redis`, `kafka`, `jpa`, `sse`, `ai`)끼리, 인바운드 기술 패키지(`wikimedia`, `kafka`, `web`)끼리 서로 참조하지 않습니다.

## 속보 이력 저장

속보 한 건이 `burst_history` 한 행입니다. 편집 이벤트는 초당 수십 건이고 윈도우 상태는 Redis가 맡으므로 저장하지 않습니다.

| 컬럼 | 의미 |
| :--- | :--- |
| `id` (UUID, PK) | 코어가 속보를 판정할 때 만든 `burstId`. Kafka 작업과 화면 카드가 같은 값을 들고 다닙니다 |
| `wiki`, `title`, `level` | 위키, 문서, `LOCAL`/`GLOBAL` |
| `edit_count`, `human_edit_count`, `unique_editor_count`, `active_wiki_count` | 판정에 쓴 최근 5분 집계 |
| `summary_status` | `PENDING` → `PROCESSING` → `COMPLETED`(AI 요약) 또는 `FALLBACK`(통계 문구) |
| `summary_outcome` | `AI`, `STATS_EMPTY`, `STATS_EXHAUSTED`, `STATS_PUBLISH_FAILED` |
| `summary`, `summary_elapsed_ms` | AI 요약 본문과 소요 시간. 폴백이면 비어 있습니다 |
| `summary_attempts` | 요약 처리를 시작한 횟수. Kafka 재시도와 수동 재시도를 셉니다 |
| `detected_at`, `summarized_at` | 감지 시각, 요약 확정 시각 |

인덱스는 최근 목록 조회용 `(detected_at DESC)`와 문서별 이력용 `(wiki, title, detected_at DESC)`입니다. 상태 값은 CHECK 제약으로 막고, 스키마는 Flyway(`db/migration/V1__create_burst_history.sql`, 아웃박스 `V2__create_burst_task_outbox.sql`)만 바꿉니다. Hibernate는 `ddl-auto=validate`로 엔티티와 스키마가 어긋나면 시작을 거부합니다.

기록 시점은 세 곳입니다.

| 시점 | 호출 | 행의 변화 |
| :--- | :--- | :--- |
| 쿨다운을 얻어 속보 확정, 알림 전 | `saveDetected`(이력과 요약 작업을 한 트랜잭션) | `PENDING` 행 생성, 아웃박스 행 생성 |
| 요약 컨슈머가 작업을 꺼낸 직후(재시도마다) | `recordProcessing` | `PROCESSING`, 시도 횟수 +1 |
| 요약이 끝났을 때 | `recordSummary` | `COMPLETED`/`FALLBACK`, 사유, 본문, 소요 |

`GET /api/bursts?limit=20`은 감지 시각이 늦은 순으로 돌려줍니다(기본 20, 1~100으로 보정). 인증과 페이지네이션은 없습니다.

## 속보 판정 규칙

`EditBurstDetectionService`는 이벤트 하나를 받을 때마다 아래를 차례로 확인합니다. 창의 시각은 이벤트의 편집 시각이 아니라 컨슈머가 처리한 시각(주입한 `Clock`의 현재 시각, 운영 기본값은 `Clock.systemUTC()`)입니다.

1. 같은 위키, 같은 문서의 최근 5분 편집이 3회 이상
2. 그 문서의 최근 5분 고유 편집자가 2명 이상 (봇 계정도 편집자 수에 포함)
3. 사람 편집이 1회 이상 (전체 편집 수 − 봇 편집 수 ≥ 1)
4. 같은 문서는 알림 후 5분 동안 다시 알리지 않음 (쿨다운, Redis `SET NX PX`)
5. 같은 제목이 최근 5분 안에 서로 다른 위키 2곳 이상에서 편집되었으면 글로벌 속보, 아니면 단일 언어 속보

코어에 들어오기 전에 `WikimediaEditKafkaListener`가 본문(namespace 0)의 `edit`/`new`만 남깁니다. 식별자가 `wiki`로 끝나지 않는 위키와 `wikidatawiki`, `commonswiki`는 버립니다.

## 설계 결정과 트레이드오프

### 1. LLM 호출을 단일 파티션 Kafka 큐로

- **선택**: 속보 카드는 판정 즉시 보내고, 요약 작업만 `wiki-burst-summary`(파티션 1)에 넣어 `concurrency = 1` 컨슈머가 한 건씩 처리합니다. 2026-11-12에 `ThreadPoolTaskExecutor` 병렬 워커에서 이 구조로 바꿨습니다. 경위는 [트러블슈팅 1](#1-llm-60초-타임아웃-병렬-워커와-단일-큐-그리고-공급자-교체)에 적었습니다.
- **얻은 것**: 같은 컨슈머 그룹 안에서는 LLM 호출이 순서대로 하나씩만 일어납니다. 작업이 JVM 메모리가 아니라 브로커에 쌓이므로, 재시작해도 커밋되지 않은 작업은 다시 받을 수 있습니다(설계상 기대이며, 재시작 상황은 따로 검증하지 않았습니다).
- **대가**: 처리량은 LLM 한 건의 지연에 묶입니다. 모델 호출이 실패하면 에러 핸들러가 2초 뒤 한 번 더 시도하고, 그동안 뒤 작업이 기다립니다(계산상 한 작업 최대 약 44초). 재시도를 소진하면 원본을 `wiki-burst-summary.DLT`에 남기고 카드는 통계 문구로 바꿉니다. `auto-offset-reset=latest`, 발행 실패는 수동 재시도, 토픽 복제 1이라 유실이 없다고 보장하지는 않습니다.
- **다음 단계**: 단일 파티션에서는 차단 재시도가 순서를 지키므로 지금 구조를 유지합니다. 재시도 대기 중에도 뒤 작업을 처리해야 하면 `@RetryableTopic` 같은 재시도 토픽을 검토합니다.

### 2. 슬라이딩 윈도우를 Redis ZSET으로

- **선택**: 문서·봇·사용자·글로벌 키의 기록, 정리, 카운트를 Lua 스크립트 하나(`EVALSHA`)로 실행합니다. score는 처리 시각(ms), 문서 멤버는 이벤트 ID, 키 TTL은 10분입니다. 쿨다운은 `SET NX PX`로 잡고, 값에는 앱 `Clock` 기준 until(`now + 5분`)을 넣습니다.
- **얻은 것**: 고정 구간과 달리 경계에서 끊기지 않는 5분 창을 얻습니다. 앱을 재시작해도 윈도우와 쿨다운이 Redis에 남고, 인스턴스끼리 쿨다운을 공유합니다.
- **대가**: 스크립트가 키 4개를 다루므로 Redis Cluster에서는 같은 슬롯이어야 하는데, 지금은 단일 노드를 전제로 합니다. 처리 시각 기준이라 Kafka lag가 한꺼번에 풀리면 흩어진 편집이 5분 안에 몰린 것처럼 보일 수 있습니다. 쿨다운의 재오픈 판단은 앱 `Clock`이고 `PX` 만료는 Redis 서버 시계라, 두 시계가 어긋나면 경계가 흔들립니다.
- **다음 단계**: 클러스터로 나누면 스크립트의 키를 같은 해시 슬롯에 두는 해시 태그가 필요합니다.

이벤트 한 건의 Redis 왕복은 템플릿 명령 호출 수입니다. 파이프라인을 쓰지 않습니다. 변경 전은 명령을 나누어 호출하던 때이고, 변경 후는 윈도우 스크립트와 쿨다운 스크립트입니다. 변경 후 값은 윈도우와 쿨다운 스크립트를 모두 워밍업한 뒤 센 값이고, `INFO commandstats`로 EVAL 재전송이 없음을 확인했습니다(출처: `RedisRoundTripIT`, 2026-11-14). 지연 시간은 재지 않았습니다.

| 시나리오 | 변경 전 | 변경 후 |
| :--- | ---: | ---: |
| 속보가 아닌 사람 편집 | 8 | 1 |
| 속보가 아닌 봇 편집 | 10 | 1 |
| 속보를 여는 편집 | 14 | 2 |
| 쿨다운 중인 편집 | 12 | 2 |

### 3. 헥사고날 코어

- **선택**: 판정 규칙과 요약 흐름은 포트(`WindowStateStorePort`, `CooldownPort`, `BurstNotificationPort`, `BurstTaskPublishPort`, `BurstTaskOutboxPort`, `ArticleSummaryPort`, `BurstHistoryPort`, `EditBroadcastPort`)에만 의존하고, 구현은 `CoreConfig`에서 묶습니다. 요약 소비·폴백·재큐잉 규칙도 어댑터가 아니라 코어(`BurstSummaryService`)에 있어, Kafka 컨슈머는 역직렬화와 지표 기록만 합니다.
- **얻은 것**: Redis 대신 테스트 소스의 `InMemoryWindowStateAdapter`와 `InMemoryCooldownAdapter`를 끼워 Spring 없이 판정 규칙을 테스트합니다. 요약 모델을 다섯 개 거치고 공급자를 NVIDIA NIM에서 Groq로 바꾸는 동안, 코어는 바꾸지 않고 `ArticleSummaryPort` 구현과 설정만 교체했습니다. 시간은 생성자로 주입한 `Clock`으로 읽으므로, 테스트에서 가변 시계로 5분 경계와 쿨다운 만료를 재현합니다.
- **대가**: 방향 규칙을 지키려고 둘이 함께 쓰는 값(SSE 연결 목록, 지표 이름)은 `adapter.shared` 패키지에 두었습니다. 토픽 이름은 공유 코드 대신 설정값으로 옮겼습니다. 어댑터 계층 안에 "공유"라는 세 번째 갈래가 생긴 셈입니다. 또 쿨다운 판정 시각은 앱 `Clock`이고 키 만료는 Redis 서버 시계라서, 두 시계가 어긋나면 경계가 흔들립니다. 그래도 `NX`만 쓰고 `Clock`을 무시하면 `until <= now` 재오픈과 가변 시계 테스트를 잃어서, 값에 until을 남깁니다.
- **다음 단계**: 두 시계 차이가 문제가 되면 Redis `TIME`을 기준 시각으로 쓰는 방식과 비교합니다.

### 4. 이력과 요약 작업은 PostgreSQL에 함께 남기고, 요약 작업은 아웃박스로 내보낸다

- **선택**: 속보 1건을 1행으로 저장하고, 쓰기 한 번을 짧은 트랜잭션 하나로 끝냅니다. 식별자는 DB 시퀀스가 아니라 코어가 만드는 UUID입니다. 감지 때는 이력 행과 요약 작업 행(`burst_task_outbox`)을 한 트랜잭션으로 저장하고(`BurstTaskOutboxPort.saveDetected`), `BurstTaskRelayScheduler`가 1초마다 아웃박스를 저장 순서대로 읽어 Kafka로 발행한 뒤 행을 지웁니다. 쓰기 실패는 어댑터가 삼키고 `wikibard.history.write.failures`로만 셉니다. 풀의 연결 대기 시간은 기본 30초에서 1초로 줄였습니다.
- **얻은 것**: 이력과 요약 요청이 함께 저장되거나 함께 저장되지 않으므로, 앱이 감지와 발행 사이에 죽어도 이력만 남고 요약 요청이 사라지는 일이 없습니다. 발행에 실패하면 행이 아웃박스에 남아 다음 회차에 다시 나갑니다. Kafka, Redis, LLM 호출은 JPA 트랜잭션에 참여할 수 없고 LLM 호출은 1초 이상 걸립니다. 요약 시작과 완료를 서로 다른 트랜잭션으로 나눠 DB 커넥션을 LLM 호출 동안 잡지 않습니다. 이력 쓰기가 실패해도 쿨다운은 이미 소비되었으므로 예외를 전파하면 속보가 유실되는데, 삼키면 알림은 이어지고 카드는 통계 문구로 확정됩니다. 요약 결과 기록은 id 기준 단일 UPDATE라 Kafka 재전달과 수동 재시도에도 행이 늘지 않고 마지막 결과로 남습니다. 요약 시작 기록은 시도 횟수를 세는 용도라 재전달마다 `summary_attempts`가 하나씩 늘어납니다.
- **대가**: 요약 요청이 DB에 의존하게 되었습니다. 감지 때 DB에 저장하지 못하면 이력도 요약 작업도 남지 않고, 알림은 나가되 카드는 통계 문구로 확정됩니다(`stats_publish_failed`로 셉니다). 요약이 DB 복구 뒤로 미뤄지는 것이 아니라 그 속보의 요약이 없어집니다. 연결 대기를 1초로 줄였으므로 순간적인 연결 부족에도 같은 일이 생길 수 있고, DB가 죽어 있는 동안에는 쓰기마다 최대 1초를 씁니다(회로 차단기 없음). 릴레이는 적어도 한 번(at-least-once) 발행하므로 발행 직후 삭제 전에 앱이 죽으면 같은 작업이 두 번 나가 요약이 한 번 더 돌고 `summary_attempts`가 하나 늘 수 있습니다. 앱 인스턴스를 여러 개 띄우면 릴레이끼리 같은 행을 읽을 수 있습니다(행 잠금 없음). 한 작업의 발행이 실패하면 그 회차의 나머지 작업은 다음 회차로 미룹니다. 요약은 최대 약 1초(릴레이 주기) 늦게 시작합니다.
- **다음 단계**: 여러 인스턴스를 띄우면 `FOR UPDATE SKIP LOCKED`로 행을 점유하는 방식을 검토합니다. 쌓인 아웃박스 행 수를 지표로 노출하는 것도 후보입니다. 이력이 커지면 `detected_at` 기준 파티셔닝이나 보관 기간 정리를 검토합니다.

### 5. 브라우저 전송은 SSE

- **선택**: 서버에서 브라우저로 가는 단방향 푸시라 `SseEmitter`와 `EventSource`를 씁니다. 브라우저에서 서버로 가는 요청은 재시도 버튼 하나라 `POST /api/stream/burst/retry`로 충분합니다.
- **얻은 것**: WebSocket 없이 단순하게 구현합니다. 서버는 `summary_status`로 `PROCESSING`/`FAILED`만 보내고, `(AI 대기 중)`·`(AI 요약)`·`(통계 요약)` 표시는 브라우저가 정합니다. 종료할 때 `@PreDestroy`에서 모든 Emitter를 `complete()`합니다.
- **대가**: `Last-Event-ID`를 쓰지 않아, 재연결 사이에 놓친 이벤트는 다시 받지 않습니다.

### 6. 누적 diff는 리비전 조회 + compare 한 번

- **선택**: 편집 횟수만큼 diff를 부르지 않습니다. `action=query&prop=revisions`로 최근 리비전을 최대 50개 받은 뒤, 가장 오래된 리비전의 `parentid`부터 최신 `revid`까지 `action=compare`를 한 번 부릅니다. 둘이 같으면 compare를 생략하므로 MediaWiki 호출은 최대 2회입니다.
- **얻은 것**: 편집이 많아도 호출 수가 늘지 않습니다.
- **대가**: 추가된 줄만 평문으로 바꿔 500자로 자르므로 삭제된 내용은 요약에 들어가지 않습니다. 가져온 리비전이 꼭 최근 5분 편집과 같지는 않습니다.

## 트러블슈팅

### 1. LLM 60초 타임아웃: 병렬 워커와 단일 큐, 그리고 공급자 교체

모든 시각은 2026-11-12 KST, 공급자는 NVIDIA NIM입니다. 실제로 확인한 것과 추정을 나눠 적었습니다.

**증상 (로그로 확인)**

- 10:44에 요약을 `ThreadPoolTaskExecutor`(core=4, max=8) 병렬 워커로 처리하도록 바꾸고(`4c48dfa`), 11:10에 구간별 측정 로그를 추가했습니다(`fe96f7c`).
- 11:44 로그 6건(모델 `z-ai/glm-5.3-flash`)에서 스레드 풀 대기는 1–2ms, 위키 API는 0.69–1.43s였습니다. LLM 추론은 31.7s, 32.1s, 42.1s, 56.4s였고, 나머지 2건은 60.0s에서 OkHttp 타임아웃(`InterruptedIOException: timeout`)으로 끝났습니다.
- 12:00:36, 12:00:50, 12:00:59에 세 건이 거의 동시에 LLM을 호출했고, 두 건이 60004ms, 60006ms에서 타임아웃으로 끝났습니다.
- HTTP 429, 메모리 부족, 재시작으로 인한 작업 유실은 기록되지 않았습니다.

**원인 추적**

- 구간을 나눠 보니 대기와 위키 API는 짧았고, 지연은 LLM 추론 구간에 몰려 있었습니다(로그로 확인).
- 동시 호출이 겹칠 때 타임아웃이 난 점으로 보아, 공급자 쪽 동시 처리 한도에 걸려 요청이 대기했을 가능성이 있다고 보았습니다(추정, 검증하지 않음).
- 메모리 큐를 키우면 OOM이나 재시작 시 작업 유실 위험이 있다는 점도 고려했습니다(설계 단계의 우려이며, 실제로 일어나지는 않았습니다).

**검토하고 버린 대안**

- `Semaphore(1)`로 동시 진입을 막고 나머지는 바로 통계 문구로 끝내는 방식: 정상 요청을 버리게 되어 제외했습니다.
- 단일 스레드 풀(`queueCapacity=5`)에 `AbortPolicy`나 `DiscardOldestPolicy`를 거는 방식: 모든 속보는 결국 처리해야 하고, 메모리 큐의 한계도 그대로라 제외했습니다.
- `CallerRunsPolicy`: Kafka 컨슈머 스레드가 막히므로 처음부터 제외했습니다.
- 대기 중인 여러 건을 묶어 요약하는 마이크로 배치: 검토만 하고 구현하지 않았습니다.

**1차 조치: 단일 파티션 Kafka 큐 (15:13, `79f1910`)**

- 요약 작업을 `wiki-burst-summary`(파티션 1) 토픽에 넣고 단일 컨슈머가 순서대로 처리하게 바꿨습니다. 이때 모델은 NIM의 `deepseek-ai/deepseek-v4.1-flash`였습니다.
- 결과적으로 증상은 남았습니다. 15:28:33 로그에서 `llm=60529ms` 타임아웃 뒤 자동 재시도 1회(60초)가 이어져 단일 컨슈머가 약 122초 묶였고, 뒤 카드 3건이 `(AI 대기 중)`에 머무는 것을 로그와 화면에서 확인했습니다.

**2차 조치: 공급자 교체 (15:52)**

- 요약 모델을 Groq `openai/gpt-oss-120b`로 바꿨습니다. 16:07에는 체감상 2초 안팎으로 처리됐지만, 그때는 구간 로그를 남기지 않았습니다.

**확인**

- 2026-11-14 로컬 실행(n=38)에서 요약 1회 합계 중앙값 2.23s, LLM 구간 중앙값 1.12s였습니다([측정](#측정)).
- 현재 설정은 `spring.ai.openai.timeout=15s`, `max-retries=0`입니다.

**배운 점**

- 단일 파티션 큐는 한 건씩 순서대로 처리하는 구조와 브로커 버퍼를 주었지만, 타임아웃 자체를 고치지는 못했습니다. 근본 원인은 LLM 공급자의 응답 지연이었고, 공급자를 바꿔서 해결했습니다.
- 구조를 바꾸기 전에 구간별로 먼저 재야 했습니다.
- 컨슈머 스레드 안에서 재시도하면 실패 한 건이 뒤 작업 전체를 막습니다. 지금은 재시도를 1회, 2초 간격으로 제한하고, 소진되면 DLT로 넘깁니다.

### 2. 이벤트 하나 때문에 원천 스트림 전체가 끊김 (`bot: null`)

**증상**: 2026-11-14 16:15:30 KST 로컬 로그에 `DecodingException: ... Cannot map null into type boolean`이 찍히고 Wikimedia SSE 연결이 끊겼습니다.

**원인**: DTO의 `bot` 필드가 원시 `boolean`이었습니다. 스펙상 필수가 아닌 이 필드가 `null`로 오자 디코딩이 실패했고, 그 실패가 Flux 전체의 에러가 되어 `retryWhen`이 스트림을 통째로 다시 연결했습니다. 당시에는 `Last-Event-ID`를 쓰지 않아 재연결 사이의 이벤트를 받지 못했습니다.

**해결 (`9f9afe0`)**

- DTO의 `bot`을 `Boolean`으로 바꾸고, `toDomain()`에서 `null`을 `false`로 처리했습니다.
- SSE 본문을 문자열로 받은 뒤 한 건씩 파싱합니다. 파싱에 실패하면 그 한 건만 로그를 남기고 건너뜁니다.
- 연결 자체가 끊길 때만 `retryWhen`(1초부터 최대 1분, 지터 0.5)이 재연결합니다.

**확인**: `bot`이 `null`일 때, 필드가 없을 때, `true`일 때를 각각 확인하는 단위 테스트 3개를 추가했습니다.

**배운 점**: 외부 스키마의 선택 필드는 래퍼 타입으로 받습니다. 한 건의 실패가 스트림 전체로 번지지 않도록 실패 범위를 메시지 단위로 좁힙니다.

### 3. SSE 재연결 대기가 누적되는 설정

**증상**: 약 15분 간격으로 끊김 WARN이 남고, 재연결이 성공했다는 로그는 없었습니다.

**원인**: `transientErrors` 없이 실행 이후 누적 재시도 횟수로 지연을 계산했습니다. Wikimedia는 서버에서 약 15분마다 연결을 끊습니다(출처: wikitech EventStreams 문서, "Server-side enforced timeout").

**조치**: `d8e0393`에서 `transientErrors(true)`를 켰고, `5f7003f`에서 `Last-Event-ID`로 이어 받습니다. `6172581`에서 서버가 4xx로 이어 받기 위치를 거절하면 그 위치를 비우고 최신 위치부터 다시 받습니다.

**확인**: 단위 테스트로 백오프 설정과 재연결 헤더를 확인했습니다.

**배운 점**: 정상적으로 이벤트를 받은 뒤의 끊김도 누적 횟수에 넣으면 대기가 커집니다. 실제 공백 길이는 재지 않았으므로 계산상 최대 60초(지터 포함)라고만 적습니다.

## 측정

> 출처: 2026-11-14 16:03–17:58 KST 한 번의 로컬 실행. macOS, Java 21.0.4, Groq `openai/gpt-oss-120b`. 측정 실행은 2026-11-14 16:03 시작 코드이며, 요약 성공 경로는 이후 커밋에서 바뀌지 않았습니다. p95는 nearest-rank이며 n=38이라 참고값입니다.

- `[BURST-TASK-QUEUE] wait=...ms`: 속보 판정부터 요약 컨슈머가 작업을 꺼낼 때까지의 큐 대기
- `[BURST-PERF] total=...ms [revisions=..., diff=..., llm=...]`: 요약 시도 1회의 구간별 시간

| 항목 | n | 중앙값 | 범위 | p95 |
| :--- | ---: | :--- | :--- | :--- |
| 요약 1회 합계 (`total`) | 38 | 2.23s | 1.69–3.18s | 3.05s |
| 위키 리비전 조회 (`revisions`) | 38 | 0.62s | 0.33–0.95s | 0.95s |
| 위키 누적 diff (`diff`) | 38 | 0.37s | 0–0.79s | 0.61s |
| LLM (Groq) (`llm`) | 38 | 1.12s | 0.78–1.90s | 1.85s |
| 큐 대기 (`wait`) | 40 | 9ms | 3–49ms | 28ms |

요약 작업 40건 중 LLM까지 간 것은 38건입니다. 제외한 2건은 metawiki 문서이고, 위키 재료를 못 가져와 LLM을 부르지 않았습니다. 이 실행 이후 수집 단계에서 위키백과가 아닌 위키는 빼도록 바꿨습니다.

MediaWiki 호출 두 번(리비전 조회 + compare)의 중앙값 합은 약 1.0s로, LLM(약 1.1s)과 비슷한 비중입니다. 다음 개선 대상은 LLM만이 아니라 위키 API 호출입니다.

같은 실행에서 확인한 사실:

- 5초 이상 걸린 요약 0건
- LLM 타임아웃, HTTP 429, 요약 예외 0건
- 같은 문서의 반복 요약 작업 0건(제목 40개가 모두 다름)

카드에 표시되는 `(AI 요약 · Xs)`는 성공한 시도 1회의 시간입니다. 큐 대기, 실패한 첫 시도, 재시도 전 대기(2초)는 포함하지 않습니다.

### 실행 중 지표

지표는 이름과 태그 조합을 시작할 때 0으로 등록합니다. 태그에는 문서 제목, 위키, 사용자를 넣지 않습니다.

| 이름 | 종류 | 태그 | 의미 |
| :--- | :--- | :--- | :--- |
| `wikibard.summary.outcome` | Counter | `result` = `ai` / `stats_empty` / `stats_exhausted` / `stats_publish_failed` | 요약 작업 하나가 끝난 방식. `stats_publish_failed`는 요약 작업을 아웃박스에 저장하지 못한 경우 |
| `wikibard.summary.duration` | Timer | 없음 | AI 요약 성공 1회의 소요 |
| `wikibard.summary.queue.wait` | Timer | 없음 | 요약 큐 대기 |
| `wikibard.outbox.relayed` | Counter | 없음 | 아웃박스에서 Kafka로 발행하고 지운 작업 수 |
| `wikibard.outbox.relay.failures` | Counter | 없음 | 발행 실패로 회차를 멈췄거나 아웃박스를 읽고 지우지 못한 횟수 |
| `wikibard.kafka.delivery.failures` | Counter | `topic` = `wiki-recentchange` / `wiki-burst-summary` | 에러 핸들러 재시도 리스너 호출 1회 |
| `wikibard.kafka.dlt` | Counter | `topic` = 위 두 원본 토픽 | DLT 발행이 성공한 레코드 |
| `wikibard.ingest.events` | Counter | `result` = `published` / `filtered` / `parse_failed` | 수집 이벤트를 발행·제외·파싱 실패로 구분 |
| `wikibard.ingest.publish.failures` | Counter | 없음 | 수집 Kafka 발행 콜백의 실패. `published`와 따로 셉니다 |
| `wikibard.ingest.sse.connections` | Counter | 없음 | SSE 연결마다 첫 이벤트를 받은 횟수 |
| `wikibard.history.write.failures` | Counter | `operation` = `record_detected` / `record_processing` / `record_summary` / `outbox_save` | 삼킨 DB 쓰기 실패. `record_detected`는 감지 때 이력과 요약 작업을 함께 저장하지 못한 경우, `outbox_save`는 수동 재시도의 요약 작업만 저장하지 못한 경우 |
| `wikibard.consume.events` | Counter | `result` = `article` / `skipped` | 본문 편집을 코어까지 처리한 횟수와, 본문이 아니어서 건너뛴 횟수 |

요약 성공률은 `ai` / (`ai` + `stats_empty` + `stats_exhausted` + `stats_publish_failed`)이고, 통계 폴백 비율은 1 − 성공률입니다. 수집 처리량은 두 시점의 `wikibard.ingest.events{result=published}` 차이 ÷ 간격(초)입니다.

이 지표로 잰 실행 결과는 아직 없습니다. 앞의 지연 표 값은 로그에서 뽑은 것입니다.

한 요약 작업은 `wikibard.summary.outcome` 중 하나로 끝납니다. 형식이 깨진 페이로드는 outcome 없이 DLT 카운터만 오릅니다. 재시도 소진 시 DLT와 `stats_exhausted`가 함께 오르는 것을 `KafkaDeadLetterIT`로 확인합니다. 수집의 발행·제외·파싱 실패와 소비의 본문·건너뜀은 `WikimediaSseIngestAdapterTest`, `WikimediaEditKafkaListenerTest`로 확인합니다.

```bash
curl -s localhost:8080/actuator/metrics/wikibard.summary.outcome?tag=result:ai
```

## 테스트

```bash
./gradlew unitTest   # integration 태그 제외, Docker 불필요
./gradlew test       # 통합 테스트 포함, Docker 실행 중이어야 함
```

아래 개수는 2026-11-23 커밋 `e9b3afd`에서 `./gradlew test --rerun-tasks`를 실행한 결과(136개, 실패 0)이고, 클래스별 개수도 실행 결과와 같습니다. 통합 테스트는 Kafka, Redis, PostgreSQL을 Testcontainers로 띄웁니다.

| 테스트 | 대상 | 방식 | 개수 |
| :--- | :--- | :--- | ---: |
| `HexagonalArchitectureTest` | 코어는 `java.*`만 참조, 어댑터는 `config` 비참조, 인바운드와 아웃바운드 어댑터 상호 비참조, 어댑터는 `core.service` 비참조, `shared`의 방향 비참조, 기술 패키지끼리 비참조 | ArchUnit, Docker 불필요 | 8 |
| `EditBurstDetectionServiceTest` | 속보 판정 규칙(임계값, 고유 편집자, 봇만 편집, 쿨다운, 글로벌 판정, 아웃박스 저장, 저장 실패 시 알림은 보내고 카드는 통계 폴백, 5분 경계), 편집 전달, 감지 이력 기록, `burstId` 일치 | `InMemoryWindowStateAdapter`, `InMemoryCooldownAdapter`, 가변 `Clock`으로 Spring 없이 단위 테스트 | 21 |
| `BurstSummaryServiceTest` | 아웃박스 저장 실패 시 `FAILED`와 통계 폴백, AI·빈 요약 결과, 모델 실패 시 시도만 기록, 폴백 사유, `burstId` 없는 작업 | 가짜 포트로 단위 테스트 | 7 |
| `BurstHistoryQueryServiceTest` | 조회 limit 보정 | 단위 테스트 | 3 |
| `BurstSummaryKafkaListenerTest` | 요약 성공(`ai`)과 소요·큐 대기, 빈 응답의 즉시 통계 폴백(`stats_empty`), 요약 불가 예외는 outcome 없음, 잘못된 JSON, 빈 페이로드, `burstId` 없는 옛 메시지, 소진 후 통계 폴백(`stats_exhausted`) | 가짜 포트와 `SimpleMeterRegistry`로 단위 테스트 | 8 |
| `BurstTaskRelayServiceTest` | 저장 순서대로 발행하고 아웃박스에서 지움, 첫 실패에서 멈추고 나머지는 다음 회차로 미룸, 복구 뒤 남은 작업 발행, 빈 아웃박스, 읽기 실패는 예외 전파 | 가짜 포트로 단위 테스트 | 5 |
| `BurstTaskRelaySchedulerTest` | 발행 수 지표, 실패 회차 지표, 예외를 삼켜 스케줄 유지 | 단위 테스트 | 3 |
| `KafkaBurstTaskPublishAdapterTest` | 발행 실패 시 future 실패, 성공 시 future 완료 | 단위 테스트 | 2 |
| `SseBurstNotificationAdapterTest` | 쉼표가 든 제목과 레벨·`burstId` 전달, 빈 통계·빈 요약 처리 | Mockito로 단위 테스트 | 4 |
| `WikimediaEditKafkaListenerTest` | 잘못된 JSON은 예외, 본문이 아닌 이벤트는 `skipped`, 본문 편집은 `article`이고 코어를 한 번 부름 | 단위 테스트 | 3 |
| `WikimediaSseIngestAdapterTest` | 재연결 백오프의 `transientErrors`, `Last-Event-ID` 이어 받기와 `published`·연결 수, 4xx면 이어 받기 위치를 버림, 위키백과가 아닌 이벤트는 `filtered`, JSON이 아니면 `parse_failed` | 단위 테스트 + JDK `HttpServer` 스텁 | 6 |
| `KafkaErrorHandlingConfigTest` | 토픽별 재시도 횟수와 간격 | Spring 없이 `BackOff`를 확인 | 3 |
| `SoundscapeControllerTest` | 재시도 작업의 `triggeredAt`이 주입한 `Clock`과 같고 `burstId`를 이어 씀 | Spring 없이 단위 테스트 | 1 |
| `BurstHistoryControllerTest` | JSON 응답 형태, 기본 limit 20, 요청 limit 전달 | `MockMvc` standalone | 3 |
| `SpringAiSummaryAdapterTest` | 리비전 파싱, 추가 줄 500자 자르기, `rvlimit` 상한 50, User-Agent 조립과 전달, compare 범위, 모델 호출 실패 시 `SummaryUnavailableException`, 재료 수집 예외는 빈 결과 | 단위 테스트 + JDK `HttpServer` 스텁 | 13 |
| `InMemoryCooldownAdapterTest` | 쿨다운이 `until == now`이면 다시 열림 | Spring 없이 단위 테스트 | 1 |
| `WikimediaChangeDtoTest` | `bot`이 `null`/없음/`true`일 때, `server_name` 읽기 | 단위 테스트 | 4 |
| `RedisWindowStateAdapterIT` | 고유 멤버 수, 같은 멤버 재관측, 키 TTL, Lua 관찰의 5분 경계·사용자 수·null 편집자 병합·인메모리와 동등·동시 관찰 | Testcontainers + `@ServiceConnection`, 태그 `integration` | 9 |
| `RedisRoundTripIT` | 이벤트 한 건의 Redis 템플릿 호출 수 | Testcontainers + `@ServiceConnection`, 태그 `integration` | 4 |
| `RedisCooldownAdapterIT` | until 시각의 재오픈, 연결이 다른 클라이언트 둘 중 하나만 획득, Redis TTL 만료, `PX` 남은 시간 | Testcontainers + `@ServiceConnection`, 태그 `integration` | 4 |
| `BurstHistorySchemaIT` | Flyway 적용 후 인덱스, 상태·사유 CHECK 제약 | `@DataJpaTest` + PostgreSQL Testcontainers, 태그 `integration` | 4 |
| `BurstHistoryJpaAdapterIT` | 시도 횟수, 요약 완료·폴백, 같은 요약 결과를 반복 기록해도 같은 행, 최근순과 limit, 없는 행 갱신(이력 행은 리포지토리로 직접 심음) | `@DataJpaTest` + PostgreSQL Testcontainers, 태그 `integration` | 6 |
| `BurstTaskOutboxJpaAdapterIT` | 이력(`PENDING`)과 작업을 함께 저장, 이력 삽입이 실패하면 둘 다 저장하지 않음과 지표, `burstId`가 없는 작업만 저장, 저장 순서와 limit, 발행한 작업 삭제 | `@DataJpaTest` + PostgreSQL Testcontainers, 태그 `integration` | 5 |
| `BurstHistoryOutageIT` | DB를 중지한 뒤 이력 쓰기 두 번과 아웃박스 쓰기 한 번이 5초 안에 끝나고 실패를 삼키며 지표를 올림(연결 대기 30초로 되돌리면 실패) | 전용 PostgreSQL Testcontainers, 태그 `integration` | 1 |
| `BurstSummaryKafkaRoundTripIT` | 아웃박스에 저장한 요약 작업이 릴레이를 거쳐 도착한 뒤 `PROCESSING`과 카드 갱신, 이력 `COMPLETED` | Kafka·Redis·PostgreSQL Testcontainers, 태그 `integration` | 1 |
| `KafkaDeadLetterIT` | 재시도 불가 메시지의 즉시 DLT와 outcome 없음, 시도 2회(재시도 1회) 후 DLT·`stats_exhausted`·`ai`·`delivery.failures`와 이력 `FALLBACK`(시도 2회)·`COMPLETED`, recentchange DLT 파티션 | Kafka·Redis·PostgreSQL Testcontainers, 태그 `integration` | 3 |
| `BurstHistoryFlowIT` | 편집 3건 처리 → 속보 판정 → 아웃박스 → 릴레이 → 요약 큐 → 이력 `COMPLETED`까지 한 흐름 | Kafka·Redis·PostgreSQL Testcontainers, 태그 `integration` | 1 |
| `WikibardApplicationTests` | 스프링 컨텍스트 로딩, `/actuator/metrics`의 요약 결과·소비 지표, `/api/bursts` 응답 | `@SpringBootTest(webEnvironment = RANDOM_PORT)`, 태그 `integration`. Docker가 있어야 통과 | 3 |

### 수동 E2E 검증

자동 테스트와 별도로 실제 Wikimedia 스트림, 로컬 Kafka·Redis·PostgreSQL, Groq 키로 앱을 띄워 확인했습니다(2026-11-17, 로컬 macOS, 각 약 8분). 자동화된 합격 기준이 있는 인수 테스트가 아니라 개발자가 직접 한 실행 검증입니다. 아웃박스(2026-11-19, `V2`)를 넣기 전 코드로 한 실행이며, 아웃박스 도입 뒤에는 다시 하지 않았습니다. 그래서 아래 결과에는 릴레이를 거치는 경로가 들어 있지 않습니다.

| 확인한 것 | 결과 |
| :--- | :--- |
| 기동 시 Flyway `V1` 적용과 헬스 | 통과 (약 5초) |
| 실제 스트림 수집·소비 | 수집 약 5천 건, 파싱·발행 실패 0 |
| 속보가 DB에 쌓임 | 통과. 감지와 요약 결과가 한 행에 이어지고, SSE `burstId`와 DB `id`가 일치 |
| AI 요약 경로 | 통과. `COMPLETED/AI`, 요약 소요 2.4–3.0s가 `[BURST-PERF]`와 일치 |
| 수동 재시도 | 통과. `burstId`가 있으면 같은 행의 시도 횟수가 오르고, 없으면 DB 불변 |
| DB 중지 중 재시도 | 요약은 기준선 2.5s보다 약 0.9s 늦은 3.4s에 나감. 이력 실패는 지표로만 집계되고 복구 후 정상 |
| 종료 | SIGTERM로 정상 종료. 한 번은 3초, 한 번은 19초(원인 미조사) |

연결 대기를 줄이기 전에는 같은 상황에서 요약이 31초 늦게 나갔습니다(Hikari 기본 30초). 이 관찰이 연결 대기 1초 설정과 `BurstHistoryOutageIT`의 근거입니다.

아직 다루지 않는 범위:

- 비차단 재시도, DLT 재처리 도구
- 이력 DB 장애의 자동 end-to-end 검증(어댑터 단위 테스트와 아래 수동 검증으로만 확인)
- 부하·처리량 측정

## 한계와 다음 단계

**주요 한계**

- **처리 보장**: 두 Kafka 리스너는 실패를 다시 던지고, 에러 핸들러가 제한된 횟수만큼 재시도한 뒤 원본을 `.DLT` 토픽에 남깁니다. DLT에 쌓인 메시지를 다시 넣는 도구는 아직 없습니다. `wiki-recentchange`를 재시도하면 같은 편집이 브라우저에 최대 세 번 갈 수 있습니다.
- **고유 편집자**: 봇 계정도 사람 수에 포함되므로, 봇 여러 계정과 사람 1회만으로도 속보가 날 수 있습니다.
- **이름 없는 편집자**: `user`가 비어 있는 이벤트는 고유 편집자 집합에서 빈 문자열 멤버 하나로 합쳐집니다. 그런 편집자가 여럿이어도 1명으로 셉니다(테스트로 고정).
- **카드 매칭 (코드상 가능성, 재현 전)**: 속보 제목과 위키는 이제 구조화된 값으로 전달되지만, 브라우저는 제목만으로 카드를 찾다가 못 찾으면 맨 위 카드를 고릅니다. 같은 제목이 다른 위키에 있으면 요약이 다른 카드에 붙을 수 있습니다.
- **위키 필터**: 수집 단계에서 `*.wikipedia.org`만 남깁니다(테스트 위키 제외).
- **글로벌 판정**: 언어판마다 제목이 다르면(예: 번역된 표기) 같은 주제로 묶이지 않습니다.
- **로컬 데모 범위**: 수동 재시도 API에는 인증, 검증, 속도 제한이 없습니다. Actuator `metrics`도 인증 없이 열려 있습니다. Howler는 cdnjs에서 `integrity` 없이 불러오고, 브라우저의 SSE `JSON.parse`에는 예외 처리가 없습니다.
- **이력 공백과 요약 누락**: 이력 쓰기는 실패하면 삼키므로(쓰기당 최대 1초) DB 장애 구간의 속보는 카드에는 나가도 이력에 행이 없고, 그 속보의 요약 작업도 만들어지지 않아 카드는 통계 문구로 끝납니다. 아웃박스는 이력과 요약 작업의 원자성만 보장하며, DB가 죽은 동안의 요약을 복구 뒤에 만들어 주지는 않습니다.
- **아웃박스 한계**: 발행은 적어도 한 번이라 중복될 수 있고, 여러 인스턴스를 띄우면 릴레이가 같은 행을 읽을 수 있습니다. 쌓인 행 수 지표와 장기 정체 알림이 없습니다.
- **편집 리스너 스레드 하나**: `WikimediaEditKafkaListener`는 `concurrency`를 지정하지 않아 컨테이너 기본값 1을 씁니다. 스레드 하나가 `wiki-recentchange` 파티션 3개를 모두 읽으므로(2026-11-23 테스트 로그에서 확인), 속보 하나의 DB 쓰기가 늦어지면(장애 중 최대 1초) 그동안 모든 편집 처리가 기다립니다. 파티션 3개는 스레드를 늘릴 여지로 남아 있습니다.
- **이력 조회 범위**: `GET /api/bursts`는 최근순 목록만 있고 인증, 페이지네이션, 문서별 필터가 없습니다. 이력 보관 기간 정리도 없습니다.
- **CI**: GitHub Actions(`.github/workflows/test.yml`)가 push와 pull_request마다 JDK 21로 `./gradlew test`를 실행하고, Testcontainers는 러너의 Docker를 씁니다. 테스트만 돌리며 정적 분석, 커버리지, 배포 단계는 없습니다.

**다음 단계 (2026-11 기준)**

- [x] Kafka `DefaultErrorHandler` + DLT, 제한된 재시도 (`775f0e2`)
- [x] SSE `Last-Event-ID` 이어 받기 (`5f7003f`)
- [ ] 비차단 재시도(재시도 토픽)와 DLT 재처리
- [x] Redis 윈도우를 Lua 스크립트로 원자화 (`af0ade6`), 쿨다운을 `SET NX PX`로 이동 (`da79ceb`)
- [x] 코어에 `Clock` 주입, 시간 경계 테스트 (`49d4fa8`)
- [x] Testcontainers로 Kafka·Redis 통합 테스트 (`33ec8f3`)
- [x] 요약 결과·Kafka 재시도·DLT·수집량 지표를 Actuator로 노출 (`344c88e`, `d624259`)
- [ ] 요약 성공률, 통계 폴백 비율, 수집 처리량 실측
- [ ] 같은 제목 다른 위키에서의 카드 매칭

## 참고

### 기술 스택

| 영역 | 사용 기술 |
| :--- | :--- |
| 언어/런타임 | Java 21 (Gradle toolchain) |
| 프레임워크 | Spring Boot 4.1.2 (`spring-boot-starter-web` + `webflux`), Spring AI 2.0.1 (`spring-ai-starter-model-openai`) |
| 메시징 | Apache Kafka 3.8.0 (KRaft 단일 노드, `docker-compose.yml`), Spring for Apache Kafka |
| 상태 저장 | Redis 7 (ZSET 슬라이딩 윈도우, `StringRedisTemplate`) |
| 이력 저장 | PostgreSQL 16, Spring Data JPA, Flyway 마이그레이션 |
| 수집 | Spring WebClient SSE + Reactor `Retry.backoff` 재연결 |
| 브라우저 전송 | Servlet `SseEmitter` |
| 관측 | Spring Boot Actuator, Micrometer |
| LLM | Groq OpenAI 호환 API, 기본 모델 `openai/gpt-oss-120b` (`GROQ_AI_MODEL`로 변경 가능) |
| 프론트엔드 | 정적 `index.html`, HTML5 Canvas, Howler.js(Web Audio) |
| 테스트 | JUnit 5, Mockito, Testcontainers(Kafka·Redis·PostgreSQL), ArchUnit |
| 빌드 | Gradle Wrapper |

### 환경 변수

실제 값은 커밋하지 않고 환경 변수로 주입합니다.

| 이름 | 용도 | 필수 |
| :--- | :--- | :--- |
| `GROQ_API_KEY` | LLM API 키 (`spring.ai.openai.api-key`) | 선택. 없으면 AI 요약을 건너뛰고 통계 문구로 폴백 |
| `GROQ_BASE_URL` | OpenAI 호환 엔드포인트 (기본 Groq) | 선택 |
| `GROQ_AI_MODEL` | 요약 모델 이름 (기본 `openai/gpt-oss-120b`) | 선택 |
| `WIKIBARD_CONTACT` | MediaWiki API 호출의 User-Agent에 붙일 연락처(이메일 또는 URL). 없으면 저장소 주소만 보냄 | 선택 |
| `WIKIBARD_DB_PASSWORD` | PostgreSQL 비밀번호. 기본값이 없고, `docker compose`도 값이 없으면 기동을 거부 | 필수 |
| `WIKIBARD_DB_URL` | JDBC URL (기본 `jdbc:postgresql://localhost:5432/wikibard`) | 선택 |
| `WIKIBARD_DB_USER` | DB 사용자 (기본 `wikibard`) | 선택 |

Kafka 주소(`localhost:9092`)는 `application.properties`에 있고, Redis는 Spring Boot 기본값(`localhost:6379`)을 씁니다. HTTP 포트는 Spring 기본값 8080을 씁니다.

### 4단계 사운드

브라우저(`index.html`)가 SSE 이벤트 종류에 따라 Hatnote 계열 샘플을 재생합니다.

| 단계 | 이벤트 | 음원 |
| :--- | :--- | :--- |
| Level 0 | 봇 편집 (`bot == true`) | `sounds/clav` 저음량 샘플 (140ms 간격 제한) |
| Level 1 | 사람 일반 편집 | `sounds/celesta`, 문서 제목으로 음을 고름 |
| Level 2 | 단일 언어 속보 (`local`) | `sounds/swells/swell1.mp3` |
| Level 3 | 글로벌 속보 (`global`) | `swell2.mp3` 또는 `swell3.mp3` 중 무작위 |

## 크레딧과 라이선스

사운드스케이프의 첼레스타, 클라비코드, 현악 스웰 샘플(`src/main/resources/static/sounds/`)은 아래 작품의 음원을 사용합니다. 고지문은 `src/main/resources/static/sounds/LICENSE`에 있습니다.

- [Listen to Wikipedia](https://github.com/hatnote/listen-to-wikipedia) (BSD 3-Clause). Copyright (c) 2013, Stephen LaPorte and Mahmoud Hashemi.
- [BitListen](https://github.com/MaxLaumeister/Listen-To-Bitcoin) (MIT). Copyright (c) 2013, Maximillian Laumeister.

편집 데이터는 [Wikimedia EventStreams](https://stream.wikimedia.org/)와 MediaWiki Action API를 사용합니다.

코드는 MIT, `sounds/` 음원은 원저작자 라이선스(BSD-3, MIT)입니다. 코드 라이선스 전문은 루트 `LICENSE`에 있습니다.
