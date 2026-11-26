# Wikibard

위키백과 편집을 실시간 음악으로 들려주고, 편집이 몰린 문서는 AI가 두 줄로 요약해 알려 주는 스트리밍 시스템입니다.

Java 21 · Spring Boot 4.1 · Kafka · Redis · PostgreSQL · Spring AI(Groq)

## 주요 기능

- **편집을 음악으로**: 전 세계 위키백과에 편집이 들어올 때마다 음이 울립니다.
  - 사람 편집은 맑은 첼레스타 한 음입니다. 문서 제목으로 24음 가운데 하나를 골라, 같은 문서는 비슷한 높이로 울립니다.
  - 봇 편집은 아주 작은 클라비코드 음으로 배경에 깔립니다. 봇 편집이 쏟아져도 0.14초에 한 번만 울립니다.
  - 편집 급증이 감지되면 현악 스웰이 길게 차오르고, 여러 언어판에서 함께 몰리면 더 큰 스웰이 울립니다.
- **편집 급증 감지**: 같은 문서에 5분 안에 3회 이상, 서로 다른 편집자 2명 이상(사람 편집 1회 이상)이 몰리면 카드를 띄웁니다. 화면과 코드에서는 이것을 속보(burst)라고 부릅니다.
- **AI 요약**: 편집 급증으로 감지된 문서의 최근 변경 내용을 LLM이 두 줄로 요약해 카드를 채웁니다. 감지부터 요약까지의 이력은 PostgreSQL에 남습니다.

## 아키텍처

```mermaid
flowchart TD
  WM["위키백과<br/>편집 스트림"] --> K1[("Kafka<br/>편집 이벤트 큐")]
  K1 --> CORE["급증 판정<br/>Redis에 최근 5분 편집 기록"]
  CORE -->|"소리 재생, 급증 카드"| UI["브라우저"]
  CORE -->|"이력과 요약 요청 저장"| PG[("PostgreSQL")]
  PG -->|"1초마다 전달"| K2[("Kafka<br/>요약 작업 큐")]
  K2 --> SUM["요약 워커<br/>변경 내용 조회 후 LLM 요약"]
  SUM -->|"두 줄 요약"| UI
```

1. 위키백과의 실시간 편집 스트림을 받아 Kafka 큐에 넣습니다.
2. 판정 코어가 편집마다 브라우저에 음을 보내고, Redis에 최근 5분 편집을 기록해 급증인지 판단합니다.
3. 급증이면 이력과 요약 요청을 PostgreSQL에 함께 저장하고, LLM을 기다리지 않고 카드부터 띄웁니다.
4. 요약 요청은 별도의 Kafka 큐를 거쳐 요약 워커가 한 건씩 처리하고, 결과로 카드를 채웁니다.

### 설계 결정

- **아웃박스**: 급증 이력과 요약 요청을 한 트랜잭션으로 저장해, 감지와 발행 사이에 앱이 죽어도 요약 요청이 사라지지 않습니다. DB 장애 때 Kafka 컨슈머가 쓰기마다 30초씩 멈추던 문제는 연결 대기를 1초로 줄여 해결했습니다.
- **Redis Lua 윈도우**: 5분 윈도우의 기록, 정리, 집계를 스크립트 한 번으로 처리해, 편집 한 건당 Redis 왕복을 8~14회에서 1~2회로 줄였습니다.
- **LLM 큐 분리**: 느린 요약을 별도 Kafka 큐로 빼서 실시간 판정을 막지 않게 했습니다. 60초 타임아웃은 구간별로 재서 원인을 LLM 추론 구간으로 좁혔고, 공급자를 바꾼 뒤 LLM 구간 중앙값이 1.1초가 됐습니다.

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

전체 136개이고, GitHub Actions가 main push와 pull request마다 실행합니다. 문서만 바뀐 경우에는 건너뜁니다.

## 라이선스

코드는 MIT입니다. 사운드 샘플은 [Listen to Wikipedia](https://github.com/hatnote/listen-to-wikipedia)(BSD 3-Clause)와 [BitListen](https://github.com/MaxLaumeister/Listen-To-Bitcoin)(MIT)의 음원이며, 고지문은 [`sounds/LICENSE`](src/main/resources/static/sounds/LICENSE)에 있습니다. 편집 데이터는 [Wikimedia EventStreams](https://stream.wikimedia.org/)와 MediaWiki Action API에서 받습니다.
