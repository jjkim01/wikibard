# Wikibard

Wikibard는 위키백과의 실시간 편집 상황을 소리로 들려주고 짧은 시간에 편집이 몰린 문서를 포착해 LLM이 두 줄로 요약해 주는 서비스입니다. Wikimedia EventStreams는 인증 없이 무료로 전 세계 편집을 SSE로 내보냅니다.

Java 21, Spring Boot 4.1, Kafka, Redis, PostgreSQL, Spring AI(Groq)

## 주요 기능

- **소리**: 편집이 들어올 때마다 소리가 재생됩니다. 사람에 의한 편집은 맑은 종소리, 봇에 의한 편집은 가볍게 튕기는 건반 소리입니다. 아이디어와 음원은 [Listen to Wikipedia](https://github.com/hatnote/listen-to-wikipedia)에서 빌려 왔습니다.
  - 음 높이는 편집으로 바뀐 바이트 수로 정합니다. 많이 바뀐 편집일수록 낮은 음이고, 24음 가운데 기준음에서 -2~+1음을 무작위로 섞습니다.
  - 0.3초 안에 새로 시작한 음이 15개면 그다음 편집은 소리 없이 건너뜁니다. 이미 울리는 음은 끊지 않습니다.
  - 음 높이와 동시 음 제한은 Listen to Wikipedia의 방식과 값을 그대로 따릅니다. 사람과 봇을 첼레스타와 클라비코드로 나눈 것과, 봇 소리를 0.14초에 한 번으로 줄인 것은 이 프로젝트에서 정했습니다.
- **속보 감지**: 같은 문서에서 최근 5분 안에 편집이 3회 이상이고 편집자가 2명 이상(봇 포함)이며 사람 편집이 1회 이상 있으면 카드를 띄웁니다. 코드에서는 이것을 속보(burst)라고 부릅니다.
- **글로벌 구분**: 속보로 감지된 문서와 같은 제목의 문서가 여러 언어판(2곳 이상)에서 함께 편집되면 글로벌 속보로 구분하고 다른 효과음을 냅니다. 제목이 글자 그대로 같아야 하므로 언어판마다 제목이 다르면 글로벌로 잡히지 않습니다.
- **요약**: 감지된 문서의 최근 변경 내용을 LLM이 두 줄로 요약해 카드를 채웁니다. 카드가 뜨고 약 2초 뒤 요약이 채워집니다.

## 아키텍처

```mermaid
flowchart TD
  WM["위키백과<br/>편집 스트림"] --> K1[("Kafka<br/>편집 이벤트 큐")]
  K1 --> CORE["본문 편집만 걸러서 소리 재생<br/>Redis에 최근 5분 편집 기록"]
  CORE -->|"소리"| UI["브라우저"]
  CORE --> COND{"속보 조건을<br/>채웠는가"}
  COND -->|"아니오<br/>소리만 재생하고 끝"| END(["종료"])
  COND -->|"예<br/>속보 카드"| UI
  COND -->|"예<br/>이력과 요약 요청 저장"| PG[("PostgreSQL")]
  PG -->|"1초마다 전달"| K2[("Kafka<br/>요약 작업 큐")]
  K2 --> SUM["요약 워커<br/>변경 내용 조회 후 LLM 요약"]
  SUM -->|"두 줄 요약"| UI
```

편집은 먼저 Kafka의 편집 이벤트 큐로 들어옵니다. 리스너가 본문 편집만 골라 브라우저로 보내 소리를 재생하고, 같은 편집으로 속보 조건을 판정합니다. 조건을 채우지 못하면 소리 재생으로 끝납니다. 조건을 채우면 카드를 띄우고 이력과 요약 요청을 DB에 저장합니다. 저장된 요약 요청은 두 번째 Kafka 큐인 요약 작업 큐를 거쳐 요약 워커가 처리합니다.

### 설계 결정

- **요약 큐 분리**: LLM 호출은 외부 네트워크와 모델 연산을 거치므로 내부 통신보다 오래 걸리고 처리 시간이 외부 서비스에 좌우됩니다. 그래서 요약은 별도 큐로 분리해 속보 판정이 기다리지 않게 했습니다. LLM 호출이 31~60초씩 걸리던 문제는 구간별 측정 로그로 지연이 LLM 추론 구간에 몰려 있는 것을 확인했고, 공급자를 NVIDIA NIM에서 Groq로 바꾼 뒤 LLM 구간 중앙값이 1.12초가 됐습니다.
- **Redis Lua 윈도우**: 편집 수를 세는 5분 윈도우는 Redis와 Lua 스크립트로 원자적으로 처리합니다. 편집 한 건당 Redis 왕복이 8~14회에서 1~2회로 줄었습니다.
- **트랜잭션 아웃박스**: 속보 이력과 요약 요청은 트랜잭션 아웃박스로 한 번에 저장하므로, 저장과 발행 사이에 앱이 죽어도 요약 요청이 사라지지 않습니다. 그 대가로 DB가 죽어 있는 동안 생긴 속보는 이력도 요약도 남지 않습니다.
- **DB 장애 격리**: 이력 쓰기에 실패해도 예외를 전파하지 않지만, 커넥션 풀(HikariCP)이 연결을 기다리는 기본 시간 30초 동안 Kafka 컨슈머 스레드가 멈춰 있었습니다. 연결 대기를 1초로 줄였고, PostgreSQL 컨테이너를 실제로 멈추는 통합 테스트가 이 동작을 지킵니다.
- **헥사고날 아키텍처**: 속보 판정 로직(코어)을 가운데 두고 Kafka, Redis, DB 같은 기술은 바깥의 어댑터로 분리했습니다. 패키지 사이의 의존 방향은 ArchUnit 규칙 8개로 검사해 규칙을 어기면 빌드가 실패합니다.

토픽 이름과 패키지 구조, 결정의 근거, 트러블슈팅, 알려진 한계는 [docs/architecture.md](docs/architecture.md)에 있습니다.

## 시작하기

필요한 것: JDK 21, Docker.

```bash
cp .env.example .env   # .env에 DB 비밀번호와 (선택) Groq API 키를 적습니다
docker compose up -d   # Redis, Kafka, PostgreSQL
./gradlew bootRun
```

`.env`는 로컬 개발 전용이며 커밋하지 않습니다. 운영 환경에서는 `.env` 대신 AWS Secrets Manager 같은 비밀 저장소에서 환경 변수로 주입합니다. Groq 키가 없으면 AI 요약 대신 통계 문구로 동작합니다.

브라우저에서 http://localhost:8080 을 열고 화면을 한 번 클릭하면 소리가 납니다.

## 테스트

```bash
./gradlew unitTest   # Docker 없이 단위 테스트
./gradlew test       # Testcontainers로 Kafka, Redis, PostgreSQL을 띄우는 통합 테스트 포함
```

테스트는 139개입니다. 단위 테스트, Testcontainers 통합 테스트, ArchUnit 구조 테스트가 함께 돕니다. GitHub Actions가 main push와 pull request마다 테스트를 돌리고, 문서만 바뀐 경우에는 건너뜁니다.

## 라이선스

코드는 MIT입니다. 사운드 샘플은 [Listen to Wikipedia](https://github.com/hatnote/listen-to-wikipedia)(BSD 3-Clause)와 [BitListen](https://github.com/MaxLaumeister/Listen-To-Bitcoin)(MIT)의 음원이며, 고지문은 [`sounds/LICENSE`](src/main/resources/static/sounds/LICENSE)에 있습니다. 편집 데이터는 [Wikimedia EventStreams](https://stream.wikimedia.org/)와 MediaWiki Action API에서 받습니다.
