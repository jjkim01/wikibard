# Wikibard 아키텍처

README의 흐름을 어댑터 단위로 풀고, 설계 결정과 트러블슈팅을 함께 적은 문서입니다.

## 1. 전체 흐름

1. Wikimedia EventStreams의 `recentchange`를 WebClient SSE로 받아 Kafka `wiki-recentchange`(파티션 3)에 넣습니다.
2. 리스너가 본문 편집만 걸러 브라우저 연결별 대기열에 넣고, 연결마다 전용 가상 스레드가 SSE로 보냅니다. 브라우저는 편집마다 공을 띄우고, 봇 편집과 사람 편집에 다른 소리를 냅니다.
3. 판정 코어가 Redis 10분 창으로 편집 급증(코드의 burst)을 판정합니다. 급증이면 PostgreSQL에 이력 행과 요약 작업 행(아웃박스)을 한 트랜잭션으로 저장한 뒤, LLM을 기다리지 않고 통계 카드를 SSE로 보냅니다.
4. 릴레이가 1초마다 아웃박스의 요약 작업을 Kafka `wiki-burst-summary`(파티션 1)로 내보내고 행을 지웁니다. 단일 컨슈머가 MediaWiki API(최대 2회)로 변경 내용을 모으고, Spring AI로 두 줄 요약을 만들어 카드를 채웁니다.
5. 요약을 시작하고 끝낼 때마다 같은 이력 행을 갱신합니다. `GET /api/bursts`로 최근 이력을 봅니다.

```mermaid
flowchart TD
    WM[Wikimedia EventStreams<br/>recentchange SSE] -->|WebClient SSE| SSEIN[WikimediaSseIngestAdapter]
    SSEIN -->|key = wiki:title| T1[(Kafka<br/>wiki-recentchange<br/>P=3)]
    T1 --> KC[WikimediaEditKafkaListener<br/>본문 ns=0, edit/new 필터]
    KC -->|DetectEditBurstUseCase| CORE[EditBurstDetectionService<br/>순수 Java 코어]
    CORE -->|EditBroadcastPort| BC[SoundscapeSseBroadcaster]
    CORE <-->|WindowStateStorePort| REDIS[(Redis ZSET)]
    CORE -->|BurstTaskOutboxPort.saveDetected| PG[(PostgreSQL<br/>burst_history + burst_task_outbox)]
    CORE -->|BurstNotificationPort| BC
    PG --> RELAY[BurstTaskRelayScheduler<br/>1초 주기]
    RELAY -->|BurstTaskPublishPort| T2[(Kafka<br/>wiki-burst-summary<br/>P=1)]
    T2 --> BSC[BurstSummaryKafkaListener<br/>concurrency=1]
    BSC -->|BurstSummaryUseCase| SUM[BurstSummaryService]
    SUM -->|ArticleSummaryPort| AI[SpringAiSummaryAdapter]
    AI --> MW[MediaWiki API]
    AI --> LLM[OpenAI 호환 LLM API<br/>기본 Groq]
    SUM -->|요약, 상태| BC
    SUM -->|recordProcessing, recordSummary| PG
    BC -->|GET /api/stream/events<br/>연결별 대기열| UI[index.html<br/>공 + 소리 + 카드]
    UI -->|POST /api/stream/burst/retry<br/>burstId만| RETRY[SoundscapeController]
    RETRY -->|BurstSummaryUseCase.retry| SUM
    BSC -.->|재시도 소진| DLT["wiki-burst-summary.DLT"]
```

- **수집**: 원천 SSE는 한 건씩 파싱하고, 실패한 한 건만 건너뜁니다. `*.wikipedia.org`가 아닌 이벤트는 Kafka에 넣지 않습니다. Wikimedia는 약 15분마다 연결을 끊으므로(wikitech EventStreams 문서), 연속 실패만 세는 백오프(1초부터 최대 1분)로 다시 붙고 `Last-Event-ID`로 이어 받습니다. 연결이 오류 없이 조용히 끊기는 경우(네트워크 전환, 중간 장비가 연결을 버림)를 잡기 위해, 30초 동안 이벤트도 주석 줄도 오지 않으면 끊긴 것으로 보고 다시 연결합니다. 서버가 오류 없이 스트림을 끝내도 같은 재연결 흐름을 탑니다. recentchange에는 초당 여러 건의 편집이 와서 30초 침묵은 정상 상황에서 생기지 않고, 같은 스트림을 중계하는 Listen to Wikipedia의 wikimon도 30초를 씁니다.
- **편집 리스너**: `concurrency`를 지정하지 않아 스레드 하나가 파티션 3개를 모두 읽습니다. 메시지 키가 `wiki:title`이라 같은 문서의 편집은 항상 순서대로 처리됩니다.
- **브라우저 전송(SSE)**: Servlet 응답 쓰기는 블로킹이라, 편집 리스너 스레드가 브라우저에 직접 쓰면 데이터를 읽지 않는 연결 하나가 리스너를 붙잡아 모든 편집 처리가 멈출 수 있습니다. 그래서 `SoundscapeSseBroadcaster`는 연결마다 256건짜리 대기열과 전용 가상 스레드를 두고, 리스너는 대기열에 넣기만 합니다. 대기열이 가득 찬 연결은 따라오지 못하는 연결로 보고 끊습니다. 동시 연결은 200개까지 받고 넘으면 503을 돌려주며, 연결은 30분 뒤 닫습니다(브라우저 EventSource가 스스로 다시 연결). 15초마다 주석 줄(`:keepalive`)을 보내 프록시가 조용한 연결을 끊지 않게 하고 끊긴 연결을 알아냅니다. 주석 줄 주기는 WHATWG HTML 표준의 SSE 작성 지침(15초 안팎)을 따랐습니다. 로컬에서 응답을 읽지 않는 연결을 7분 동안 띄웠을 때는 운영체제 버퍼가 커지며 쓰기가 막히지 않았고, 버퍼 상한(수 MB)까지 차려면 몇 시간이 걸리는 것으로 계산됐습니다. 대기열은 그 시간과 상관없이 리스너를 지킵니다.
- **소리**: 사람 편집은 첼레스타, 봇 편집은 클라비코드로 냅니다. 음 높이는 편집으로 바뀐 바이트 수(원천 이벤트의 `length.new - length.old`)로 정하고, 0.3초 안에 새로 시작한 음이 15개면 그다음 소리는 건너뜁니다. 이 두 규칙은 Listen to Wikipedia와 같은 방식입니다. 봇 소리는 0.14초에 한 번까지만 냅니다. 급증은 현악 스웰을 냅니다.

## 2. 급증 판정

`WikimediaEditKafkaListener`가 본문(`namespace == 0`)의 `edit`/`new`만 코어로 넘깁니다. `EditBurstDetectionService`는 같은 위키, 같은 문서에 대해 아래를 차례로 확인합니다. 창의 시각은 편집 시각이 아니라 처리 시각(주입한 `Clock`)입니다.

1. 최근 10분 사람 편집 3회 이상 (봇 편집은 세지 않음)
2. 최근 10분 사람 편집자 2명 이상 (봇 계정은 편집자 집합에 넣지 않음)
3. 같은 문서는 알림 뒤 10분 동안 다시 알리지 않음 (쿨다운, Redis `SET NX PX`)

창을 5분에서 10분으로 늘린 근거는 실제 편집 표본입니다. 2026-11-30 15:05~15:25에 받은 위키백과 본문 편집 4,254건을 판정 서비스에 그대로 넣었을 때, 5분 창은 속보 9건(시간당 약 27건), 10분 창은 13건(시간당 약 39건)이었습니다. 쿨다운은 창과 같은 10분으로 두었습니다. 쿨다운이 창보다 짧으면, 창에 남아 있는 같은 편집들에 새 편집 하나만 더해져도 같은 문서를 다시 알리기 때문입니다.

판정 단위는 언어판별 문서(위키와 제목)입니다. 예전에는 같은 제목이 5분 안에 다른 위키 2곳 이상에서 편집되면 글로벌 속보로 구분했습니다. 하지만 제목이 언어마다 달라 철자가 같은 제목끼리만 묶였고, 판정도 한 위키에서 속보가 뜬 뒤에만 했습니다. 이름과 달리 여러 언어판의 관심을 잡지 못해 구분을 없앴습니다(`V3__drop_burst_history_level.sql`).

봇 편집을 세지 않는 이유는 사람 한 명의 편집을 봇이 되돌리는 움직임(예: 반달리즘과 되돌리기 봇)을 속보로 잡지 않기 위해서입니다. 사람끼리의 되돌리기 다툼은 여전히 속보로 잡힙니다.

윈도우는 문서, 봇, 편집자 3개의 Redis 키(ZSET)로 나뉩니다. 편집이 들어올 때마다 세 키에 기록하고, 10분 지난 기록을 지우고, 개수를 셉니다. 이 작업을 `redis/window_observe.lua` 스크립트 하나로 묶어 Redis에 한 번만 요청하고, 스크립트가 도는 동안 다른 편집이 끼어들지 않게 했습니다. 쿨다운은 `redis/cooldown_acquire.lua`가 `SET NX PX`로 한 인스턴스만 잡게 합니다.

편집 한 건의 Redis 요청 수는 `RedisRoundTripIT`가 확인합니다.

| 시나리오 | Redis 요청 수 |
| :--- | ---: |
| 속보가 아닌 사람 편집 | 1 |
| 속보가 아닌 봇 편집 | 1 |
| 속보를 여는 편집 (윈도우 스크립트 + 쿨다운 스크립트) | 2 |
| 쿨다운 중인 편집 | 2 |

## 3. 요약 큐와 아웃박스

- **재료**: 편집 횟수만큼 diff를 부르지 않고, 최근 리비전 조회 1회와 `action=compare` 1회로 누적 변경을 얻습니다. 추가된 줄만 500자로 잘라 LLM에 넘깁니다.
- **모델**: Spring AI OpenAI 스타터로 OpenAI 호환 API를 부릅니다. 기본은 Groq `openai/gpt-oss-120b`이고, `LLM_BASE_URL`, `LLM_MODEL`, `LLM_API_KEY`로 공급자를 바꿀 수 있습니다(타임아웃 15초, 자체 재시도 없음). 키가 없거나 재료가 없으면 통계 문구로 카드를 확정합니다.
- **컨슈머**: `wiki-burst-summary`는 파티션 1개, 컨슈머 1개라 LLM 호출이 한 건씩 이어집니다.
- **실패 처리**: 에러 핸들러가 제한된 횟수만 재시도한 뒤 원본을 `.DLT`에 남깁니다. 형식이 깨진 메시지는 재시도 없이 바로 보냅니다.
- **수동 재시도**: 요약이 통계 문구로 끝난 카드에는 [재시도] 버튼이 붙고, `POST /api/stream/burst/retry`로 속보 식별자(`burstId`)만 보냅니다. 서버는 요청의 다른 값을 쓰지 않고, 저장된 이력에서 위키와 제목을 꺼내 작업을 다시 만듭니다. 이력이 요약 실패 상태(`FALLBACK`)이고 요약 시작 횟수가 5회 미만일 때만 받으며, 이 확인과 상태 변경은 조건부 UPDATE 한 번이라 동시에 여러 번 눌러도 하나만 접수됩니다(접수 202, 이력 없음 404, 재시도 불가 409). 로그인 없는 공개 API라, 같은 요청자(연결한 IP)의 재시도는 1분에 10번까지만 받고 넘으면 429를 돌려줍니다. 세기는 Redis `INCR`과 만료를 한 스크립트(`redis/rate_limit.lua`)로 처리합니다. `X-Forwarded-For` 같은 헤더는 클라이언트가 바꿀 수 있어 쓰지 않으므로, 프록시 뒤에 배포하면 프록시 설정에 맞춰 요청자 판별을 바꿔야 합니다. 위키 API 주소를 만드는 위키 식별자는 `[a-z0-9_]+wiki` 형식만 허용해 요청 목적지가 위키백과 밖으로 바뀌지 않게 합니다.

| 토픽 | 재시도 | 소진 시 |
| :--- | :--- | :--- |
| `wiki-recentchange` | 2회, 200ms부터 배수 2 | `wiki-recentchange.DLT` |
| `wiki-burst-summary` | 1회, 2초 뒤 | `wiki-burst-summary.DLT`, 카드는 통계 문구 |

- **아웃박스**: 급증의 이력 행과 요약 작업 행은 한 트랜잭션으로 저장합니다. `BurstTaskRelayScheduler`가 1초마다 최대 50건을 저장 순서대로 Kafka에 발행하고, 브로커가 받았다고 답한 행만 지웁니다. 발행이 실패하면 그 회차를 멈추고 다음 회차에 다시 보냅니다.
- **전달 보장**: 적어도 한 번입니다. 발행 직후 행을 지우기 전에 앱이 죽으면 같은 요약이 한 번 더 돌 수 있습니다. 요약 결과는 id 기준 UPDATE라 행이 늘지는 않습니다.

## 4. 이력 저장

급증 한 건이 `burst_history` 한 행입니다. 스키마는 Flyway(`V1`~`V3`)만 바꾸고, Hibernate는 `ddl-auto=validate`로 엔티티와 스키마가 어긋나면 시작을 거부합니다.

| 시점 | 호출 | 행의 변화 |
| :--- | :--- | :--- |
| 쿨다운을 얻어 급증 확정, 알림 전 | `saveDetected` (이력과 요약 작업을 한 트랜잭션) | `PENDING` 행과 아웃박스 행 생성 |
| 요약 컨슈머가 작업을 꺼낸 직후 | `recordProcessing` | `PROCESSING`, 시도 횟수 +1 |
| 요약이 끝났을 때 | `recordSummary` | `COMPLETED`(AI 요약) 또는 `FALLBACK`(통계 문구) |
| 수동 재시도를 받았을 때 | `claimRetry` (조건부 UPDATE) | `FALLBACK`이고 시도 5회 미만일 때만 `PENDING`으로 |

**DB 장애 격리**: 이력 쓰기는 Kafka 컨슈머 스레드에서 일어납니다. HikariCP의 연결 대기 기본값 30초 그대로였을 때 DB를 멈추자, 쓰기 하나가 컨슈머를 30초씩 붙잡아 요약이 31초 늦게 나갔습니다. 연결 대기를 1초로 줄이고 쓰기 실패는 삼켜 지표(`wikibard.history.write.failures`)로만 셉니다. 2026-11-17 수동 실행에서 DB 중지 중 요약은 기준선 2.5초보다 약 0.9초 늦은 3.4초에 나갔고, `BurstHistoryOutageIT`가 이 동작을 고정합니다(30초로 되돌리면 실패). 1초로 정한 근거는 정상 상태의 연결 획득 시간입니다. 2026-11-30 로컬 10분 실행(편집 초당 약 7.5건)에서 연결 획득 594회의 평균은 1.9ms, 최댓값은 7ms였고, 연결을 기다린 요청(pending)과 타임아웃은 0건이었습니다. 1초는 정상 획득 시간보다 100배 이상 길어 DB가 살아 있을 때 실패할 가능성이 낮고, 장애 때 편집 리스너가 멈추는 시간은 1초로 막습니다. 이 측정 동안 속보는 0건이라 획득 대부분은 1초마다 도는 아웃박스 릴레이의 조회였습니다. 부하가 큰 환경에서는 같은 지표(`hikaricp.connections.acquire`)를 다시 재서 정해야 합니다. 예외를 전파하지 않는 이유는, 쿨다운을 이미 잡은 뒤라 재시도해도 같은 급증이 다시 알려지지 않기 때문입니다.

## 5. 설계 결정

| 결정 | 이유 | 대가 |
| :--- | :--- | :--- |
| LLM 호출을 단일 파티션 Kafka 큐로 | 한 건씩 처리하고, 작업을 메모리가 아니라 브로커에 쌓음 | 처리량이 LLM 한 건의 지연에 묶임. 실패한 작업이 재시도하는 동안 뒤 작업이 기다림 |
| 10분 윈도우를 Redis ZSET과 Lua로 | 경계에서 끊기지 않는 창. 재시작해도 남고 인스턴스끼리 공유 | 키 3개를 한 스크립트로 다뤄 Redis Cluster에서는 해시 태그가 필요. 처리 시각 기준이라 Kafka lag가 한꺼번에 풀리면 급증처럼 보일 수 있음 |
| 헥사고날 코어 | Spring 없이 판정 규칙을 단위 테스트. LLM 공급자를 NVIDIA NIM에서 Groq로 바꿀 때 코어는 그대로 | 어댑터끼리 함께 쓰는 값(SSE 연결 목록, 지표 이름)을 둘 `adapter.shared`가 따로 생김 |
| 이력과 요약 작업을 PostgreSQL 한 트랜잭션으로(아웃박스) | 감지와 발행 사이에 앱이 죽어도 요약 요청이 사라지지 않음 | 요약 요청이 DB에 의존. DB가 죽은 동안의 급증은 이력도 요약도 남지 않음 |
| 브라우저 전송은 SSE | 서버에서 브라우저로 가는 단방향 푸시라 WebSocket이 필요 없음. 브라우저 `EventSource`가 끊기면 스스로 다시 연결 | 재연결 사이에 놓친 이벤트는 다시 받지 않음. 연결 확인(keepalive)을 직접 보내야 함 |
| 누적 diff는 리비전 조회 + compare 한 번 | 편집이 많아도 MediaWiki 호출은 최대 2회 | 삭제된 내용은 요약에 들어가지 않음 |

## 6. 트러블슈팅

### LLM 60초 타임아웃

- **증상**: 2026-11-12, 요약을 스레드 풀 병렬 워커로 바꾼 뒤 구간별 로그를 넣었습니다. 6건 중 LLM 추론이 31.7초, 32.1초, 42.1초, 56.4초였고 2건은 60초 타임아웃이었습니다. 스레드 풀 대기(1–2ms)와 위키 API(0.69–1.43초)는 짧았습니다.
- **원인**: 지연이 LLM 추론 구간에 몰려 있었습니다. 동시 호출이 겹칠 때 타임아웃이 난 것으로 보아 공급자 쪽 동시 처리 한도를 의심했지만 검증하지는 않았습니다.
- **조치**: 먼저 요약을 단일 파티션 Kafka 큐로 바꿨지만, 60초 타임아웃 뒤 재시도가 이어져 컨슈머가 약 122초 묶였습니다. 공급자를 Groq `openai/gpt-oss-120b`로 바꿨습니다.
- **결과**: 2026-11-14 로컬 실행 38건에서 요약 1회 합계 중앙값 2.23초(1.69–3.18초), LLM 구간 중앙값 1.12초, 큐 대기 중앙값 9ms였습니다.
- **배운 점**: 구조를 바꾸기 전에 구간별로 먼저 재야 했습니다. 단일 큐는 순서와 버퍼를 주었지만 타임아웃을 고치지는 못했습니다.

### 이벤트 하나 때문에 원천 스트림 전체가 끊김

- **원인**: DTO의 `bot` 필드가 원시 `boolean`이라 `null`이 오자 디코딩이 실패했고, 그 실패가 스트림 전체의 에러가 되어 연결이 통째로 다시 맺어졌습니다.
- **조치**: `Boolean`으로 바꾸고 `null`은 `false`로 봅니다. 본문을 문자열로 받아 한 건씩 파싱해, 실패를 메시지 단위로 가둡니다(`9f9afe0`).

### 재연결 대기가 계속 늘어나는 설정

- **원인**: 백오프가 실행 이후 누적 실패 횟수로 계산되어, 서버가 15분마다 끊을 때마다 대기가 길어졌습니다.
- **조치**: `transientErrors(true)`로 연속 실패만 세고(`d8e0393`), `Last-Event-ID`로 이어 받습니다(`5f7003f`).

## 7. 패키지와 의존 규칙

```text
com.tony.wikibard
├── core                순수 Java (Spring, Kafka, Redis, JPA 의존 없음)
│   ├── model           ArticleEdit, BurstTask, BurstAlert, BurstHistory, OutboxRelayReport ...
│   ├── port/in         DetectEditBurstUseCase, BurstSummaryUseCase, RelayBurstTasksUseCase, BurstHistoryQueryUseCase
│   ├── port/out        WindowStateStorePort, CooldownPort, BurstNotificationPort, BurstTaskOutboxPort,
│   │                   BurstTaskPublishPort, BurstHistoryPort, ArticleSummaryPort, EditBroadcastPort
│   └── service         EditBurstDetectionService, BurstSummaryService, BurstTaskRelayService, BurstHistoryQueryService
├── adapter
│   ├── inbound         wikimedia(SSE 수집), kafka(리스너), web(컨트롤러), scheduler(릴레이)
│   ├── outbound        redis, kafka, jpa, sse, ai
│   └── shared          SoundscapeSseBroadcaster, WikibardMeters
└── config              CoreConfig(빈 조립), Kafka 토픽과 에러 핸들러, 시계, 지표
```

`HexagonalArchitectureTest`(ArchUnit)가 다음을 검증합니다.

- 코어는 코어 자신과 `java.*`만 참조합니다.
- 어댑터는 `config`를 참조하지 않고, `core.service` 구현 대신 포트만 부릅니다.
- 인바운드와 아웃바운드 어댑터는 서로 참조하지 않습니다. 같은 방향 안의 기술 패키지끼리도 참조하지 않습니다.
- `adapter.shared`는 인바운드와 아웃바운드 어댑터를 참조하지 않습니다.

실행 중 지표는 관리 포트(`127.0.0.1:8081`)의 `/actuator/metrics`에서 `wikibard.*`로 봅니다. 서비스 포트(8080)에는 Actuator가 없고, 관리 포트는 서버 자신만 접근할 수 있습니다(`MANAGEMENT_PORT`, `MANAGEMENT_ADDRESS`로 변경). 지표에는 요약 결과, Kafka 재시도와 DLT, 수집량, 아웃박스 릴레이, 이력 쓰기 실패가 있습니다.

## 8. 한계와 다음 단계

- **단일 인스턴스 전제**: 릴레이가 행을 잠그지 않아 여러 대를 띄우면 같은 행을 함께 읽습니다(`FOR UPDATE SKIP LOCKED` 검토 대상). Redis도 단일 노드입니다.
- **편집 리스너 스레드 하나**: 급증 하나의 DB 쓰기가 늦어지면(장애 중 최대 1초) 그동안 모든 편집 처리가 기다립니다.
- **판정 기준**: 3회, 2명은 측정으로 정한 값이 아니고, 10분 창은 20분 표본 하나로 고른 값입니다. 시간대에 따른 차이는 재지 않았습니다. 사람끼리 되돌리는 편집 다툼은 걸러 내지 못합니다. 여러 언어판에 걸친 관심은 보지 않습니다. 언어판 문서를 잇는 Wikidata ID가 편집 스트림에 없어서입니다.
- **DLT 재처리 도구 없음**: DLT에 쌓인 메시지를 다시 넣는 도구와, 재시도 대기 중에도 뒤 작업을 처리하는 비차단 재시도가 없습니다.
- **측정 공백**: 부하와 처리량, 지표 기반의 요약 성공률은 재지 않았습니다.
- **로컬 데모 범위**: `docker-compose.yml`은 Redis, Kafka, PostgreSQL 포트를 127.0.0.1에만 엽니다. Docker는 포트를 기본으로 모든 네트워크에 열고 호스트 방화벽도 거치지 않는다고 공식 문서가 경고하기 때문입니다. 서비스는 로그인 없이 공개하는 구조라 인증 대신, 운영 정보(Actuator)는 127.0.0.1의 관리 포트로 분리했고, 공개 API인 수동 재시도는 실패한 속보, 시도 횟수, 요청자별 횟수(1분 10번)로 범위를 좁혔습니다. 요청 횟수 제한은 앱 안의 단순한 고정 창이라, 실제 배포에서는 앞단(nginx `limit_req`, WAF)에 두는 것이 일반적입니다.
- **카드 매칭**: 같은 제목이 다른 위키에 있으면 요약이 다른 카드에 붙을 수 있습니다(코드상 가능성, 재현 전).
- **종료 시간**: 수동 실행에서 SIGTERM 종료가 한 번은 3초, 한 번은 19초 걸렸고 19초의 원인은 조사하지 않았습니다.
