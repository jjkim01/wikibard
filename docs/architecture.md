# 펠톤 (Pelton) 아키텍처 안내서

> **기본 패키지**: `com.tony.pelton`  
> **기반 기술**: Spring Boot 4.1.2, Java 21, WebFlux, Kafka, Redis, Servlet SSE, Web Audio, Spring AI, Groq LPU

---

## 1. 프로젝트 소개

펠톤(Pelton)은 폭포수의 높은 낙차와 수압을 회전 에너지로 변환하는 '펠톤 수차'에서 착안한 실시간 분산 스트리밍 관제 시스템입니다.

전 세계 위키미디어 백과사전에서 쏟아지는 초당 수십 건의 원시 편집 스트림을 카프카로 1차 완충하고, 레디스 ZSET 슬라이딩 윈도우로 편집 가속도를 실시간 연산합니다. 이 가속도는 브라우저에서 **4단계 앰비언트 사운드스케이프(BGM)**로 청각화되며, 편집이 폭증한 속보 문서는 카프카 비동기 단일 작업 큐를 거쳐 **Spring AI 및 Groq 초고속 추론 엔진이 2줄 속보로 자동 요약**하여 관제 대시보드에 실시간 브로드캐스트합니다.

---

## 2. 핵심 데이터 파이프라인 및 감지 규칙

단순 누적 수치가 아닌 **5분 슬라이딩 윈도우 내 가속도**를 측정합니다.

### 2.1 위키미디어 글로벌 실시간 스트림 (Wikimedia EventStreams)
- **엔드포인트**: `https://stream.wikimedia.org/v2/stream/recentchange`
- **수집 및 완충**: WebClient SSE 수신 후 카프카 토픽(`wiki-recentchange`, 파티션 3개)에 적재.
- **1차 필터링**: 위키 식별자가 `wiki`로 끝나는 백과사전 본문(`namespace == 0`)의 `edit` / `new`만 통과 (`wikidatawiki`, `commonswiki` 제외).
- **속보(버스트) 판정 규칙**:
  - 같은 위키의 같은 문서에 최근 5분 내 편집 3회 이상 (`count >= 3`)
  - 고유 편집자 2명 이상 (`uniqueUsers >= 2`)
  - 사람 편집 최소 1회 이상 포함 (`userCount >= 1`, 봇 단독 작업 제외)
  - 5분 쿨다운 통과 (동일 문서는 알림 후 5분간 재알림 억제)
- **글로벌 속보**: 5분 안에 서로 다른 언어판 2곳 이상에서 동일 제목이 수정되면 `[🚨 위키 글로벌 속보]`, 한 언어판이면 `[ℹ️ 위키 속보]`로 구분.

### 2.2 4단계 사운드 계층화 모델
브라우저 플레이어(`static/index.html`)는 SSE 이벤트를 네 층의 소리로 변주합니다 (Hatnote 오픈소스 어쿠스틱 음원 이식).

| 단계 | 의미 | 소리 |
| :--- | :--- | :--- |
| **Level 0** | 봇 작업 (`bot == true`) | 잔잔한 미니 틱 (A5 880Hz 사인파). 빗소리 같은 백색소음 형성 |
| **Level 1** | 사람 일반 편집 | 맑고 은은한 C 메이저 펜타토닉 클라비코드/첼레스타 차임 |
| **Level 2** | 단일 언어 속보 (`local`) | 깊고 울림 있는 오케스트라 현악 스웰 및 공(Gong) |
| **Level 3** | 글로벌 속보 (`global`) | 묵직한 튜바/호른 저음 브라스 및 엠비언트 펄스 |

---

## 3. 속보 AI 요약 및 카프카 단일 큐 아키텍처

속보가 감지되었을 때 외부 LLM의 속도 한계와 레이턴시가 메인 스트림을 블로킹하지 않도록 **완전 비동기 작업 큐 파이프라인**을 구축했습니다.

### 3.1 N회 누적 diff 단 1회 수집
- 속보 판정 시점($N \ge 3$)에 $N$번의 API를 호출하는 비효율을 제거.
- MediaWiki API에서 시작 리비전(`baseRevId`)과 최신 리비전(`latestRevId`) 사이의 단 1회 `compare` 호출로 $N$회 전체의 **누적 본문 변경점(Cumulative Diff)**을 추출하여 LLM에 주입.

### 3.2 카프카 단일 파티션 직렬 작업 큐 (`wiki-burst-summary`)
- **버스트 감지 즉시**: 0ms 지연으로 브라우저에 파란 공과 통계 카드를 즉시 발송하고, 작업 메시지를 카프카 토픽(`wiki-burst-summary`, `partitions=1`)으로 발행(Produce).
- **단일 컨슈머 직렬 소비**: `BurstSummaryKafkaConsumer`가 `concurrency = 1`로 파티션 1개에서 작업을 FIFO 순서대로 1건씩 안전하게 소비.
- **장점**:
  - 인메모리 스레드풀 큐와 달리 속보가 폭주해도 카프카 브로커 디스크에 안전하게 Lag로 보존되어 **유실률 0%**.
  - 외부 LLM의 동시성 제약(동시 1건 호출)을 자바 락이나 세마포어 없이 카프카 파티션 구조 자체로 완벽 보장.

### 3.3 초고속 Groq LPU 엔진 연동
- OpenAI 호환 규격(`https://api.groq.com/openai/v1`)을 사용하는 Groq LPU 인프라 연동.
- 모델: `openai/gpt-oss-120b` (초당 ~500토큰 고속 추론).
- 위키 diff 수집 및 AI 요약 전 과정을 **평균 2초 내외로 완결**.

### 3.4 상태 세분화 및 장애 방어 / 수동 재시도 파이프라인
1. **상태 전이**: `(AI 대기 중)` → 카프카 컨슈머 작업 착수 시 `(AI 분석 중...)` → 완료 시 `(AI 요약 · Xs)`
2. **자동 경량 재시도**: 1차 요약 실패 시 1초 대기 후 최대 1회 재시도, 실패 시 통계 요약(`task.stats()`)으로 우아하게 폴백(Graceful Fallback).
3. **수동 재시도 REST API**: 통계로 마감되거나 발행 실패한 카드에 `[재시도]` 버튼 노출. 클릭 시 `POST /api/stream/burst/retry`를 통해 카프카 큐로 재진입.
4. **정상 셧다운(Graceful Shutdown)**: `SoundscapeSseBroadcaster`의 `@PreDestroy`를 통해 서버 종료 시 활성 SSE 연결을 0.1초 만에 즉시 해제하여 톰캣 셧다운 지연 차단.

---

## 4. 시스템 구조 (헥사고날 아키텍처)

비즈니스 코어는 순수 자바로 격리되어 있으며, 외부 수집처, 카프카, 레디스, LLM 공급자가 바뀌어도 코어 도메인은 영향을 받지 않습니다.

```text
               [ 위키미디어 실시간 인입 ]
              WikimediaSseAdapter (WebClient)
                           │
                           ▼
              토픽: wiki-recentchange (P=3)
                           │
                           ▼
                 WikimediaKafkaConsumer
                   │                 │
                   │                 └─ broadcastEdit(wiki, title, user, bot)
                   ▼
         ┌───────────────────────────────┐
         │          도메인 코어          │  ← 5분 윈도우, 고유 편집자,
         │   (WikimediaStreamService)    │    사람 편집 여부, 글로벌 판정
         └───────────────────────────────┘
             │              │          │
             ▼              │          ▼
   RedisWindowStateAdapter  │   KafkaBurstTaskPublishAdapter
   (ZSET 슬라이딩 윈도우)   │   (wiki-burst-summary 발행)
                            ▼                  │
                ConsoleNotificationAdapter     ▼
                (SSE 즉시 발송: burst)   토픽: wiki-burst-summary (P=1)
                            │                  │
                            │                  ▼
                            │       BurstSummaryKafkaConsumer (C=1)
                            │                  │
                            │                  ▼
                            │        SpringAiSummaryAdapter
                            │        (MediaWiki Diff + Groq LPU)
                            │                  │
                            └──────────────────┘
                                     │
                                     ▼ (SSE: summary_status, summary)
                          SoundscapeSseBroadcaster
                                     │
                          GET /api/stream/events
                          POST /api/stream/burst/retry
                                     │
                                     ▼
                      브라우저 플레이어 (static/index.html)
                      - 4단계 Web Audio 사운드스케이프
                      - 2-Panel 실시간 속보 관제 대시보드
```

---

## 5. 패키지 구조

```text
com.tony.pelton
├── core                         # 순수 자바 비즈니스 로직 (프레임워크 무의존)
│   ├── model                    # WikimediaChangeEvent, BurstTask
│   ├── port/in                  # WikimediaStreamUseCase
│   ├── port/out                 # WindowStateStorePort, NotificationPort, BurstTaskPublishPort, ArticleSummaryPort
│   └── service                  # WikimediaStreamService
├── adapter
│   ├── inbound                  # WikimediaSseAdapter, WikimediaKafkaConsumer, BurstSummaryKafkaConsumer
│   │   └── web                  # SoundscapeController (SSE 스트림 및 수동 재시도 REST API)
│   └── outbound                 # RedisWindowStateAdapter, ConsoleNotificationAdapter, KafkaBurstTaskPublishAdapter
│       ├── ai                   # SpringAiSummaryAdapter (위키 diff 추출 및 Groq 연동)
│       └── sse                  # SoundscapeSseBroadcaster (SSE Emitter 관리 및 브로드캐스트)
└── config                       # CoreConfig, KafkaConfig

src/main/resources
├── application.properties       # 카프카, 레디스, Groq 엔드포인트 및 롤링 파일 로깅 설정
└── static
    ├── index.html               # 2-Panel 사운드스케이프 및 AI 속보 관제 대시보드
    └── sounds/                  # 첼레스타, 클라비코드, 현악 스웰 어쿠스틱 음원 (BSD-3-Clause)
```

---

## 6. 크레딧 및 참고 (Credits)

사운드스케이프의 첼레스타, 클라비코드, 오케스트라 현악 스웰 샘플(`src/main/resources/static/sounds/`)은 아래 오픈소스 작품의 음원을 사용합니다:
- **Listen to Wikipedia** (BSD 3-Clause). Copyright (c) 2013, Stephen LaPorte and Mahmoud Hashemi.
- **BitListen** (MIT). Copyright (c) 2013, Maximillian Laumeister.

---
*작성자: jjkim01*
