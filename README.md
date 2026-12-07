# Wikibard

위키백과의 실시간 편집을 소리와 움직임으로 보여 주고, 짧은 시간에 편집이 몰린 문서를 찾아 LLM이 편집 내용을 두 줄로 요약해 주는 서비스입니다.

쉬지 않고 쏟아지는 실시간 데이터에서 의미 있는 신호를 걸러 내는 일을 해 보고 싶어 만들었습니다. Wikimedia EventStreams는 인증 없이 무료로 전 세계 위키 편집을 SSE로 내보내, 적은 비용으로 실제 스트림을 다뤄 볼 수 있습니다.

![Wikibard 실행 화면](docs/images/wikibard-demo.gif)

편집이 들어올 때마다 공이 흐르고(노란 공은 사람, 회색 공은 봇), 속보가 감지되면 파란 큰 공과 함께 카드가 뜬 뒤 약 2초 뒤에 AI 요약이 채워집니다. 카드는 화면 아래쪽에 있어 그 부분을 이어 붙였고, 소리는 담기지 않았습니다.

## 주요 기술

Java 21, Spring Boot 4.1, Kafka, Redis, PostgreSQL, Spring AI(OpenAI 호환 LLM, 기본 Groq), SSE(Server-Sent Events)

## 주요 기능

- **공 흐름 출력**: 본문 편집이 들어올 때마다 왼쪽에서 오른쪽으로 공이 흘러갑니다. 사람의 편집은 노란 공, 봇의 편집은 회색 작은 공, 속보가 감지되면 파란 큰 공으로 보여 줍니다.
- **소리 재생**: 본문 편집이 들어올 때마다 소리가 재생됩니다. 사람의 편집은 맑은 종소리, 봇의 편집은 가볍게 튕기는 건반 소리입니다. 속보가 감지되면 현악 소리가 길게 울립니다. 아이디어와 음원은 [Listen to Wikipedia](https://github.com/hatnote/listen-to-wikipedia)에서 빌려 왔습니다.
  - 편집으로 바뀐 바이트 수가 클수록 낮은 음으로 울립니다.
- **속보 감지**: 같은 문서를 10분 안에 2명 이상의 서로 다른 사람이 3번 이상 편집하면 속보로 보고, 편집 내용을 카드 형태로 브라우저에 보여 줍니다.
  - 봇의 편집은 속보 기준으로 포함하지 않습니다.
  - 한 번 속보로 감지한 문서는 10분 동안 다시 띄우지 않습니다.
- **편집 내용 요약**: 감지된 문서의 위키 본문 변경 내용을 LLM이 두 줄로 요약해 카드에 보여 줍니다. 카드가 뜨고 약 2초 뒤에 요약이 채워집니다.
  - 요약에 실패하면 요약 대신 최근 10분 편집 횟수와 편집자 수를 보여 주고, 카드의 [재시도] 버튼으로 다시 요청할 수 있습니다.
  - 위키백과 서비스 특성상 요약은 편집자가 위키에 쓴 내용을 바탕으로 하므로, 카드에 미검증 AI 요약임을 표시합니다.

## 아키텍처

```mermaid
flowchart TD
  WM["위키백과<br/>편집 스트림"] -->|"SSE로 수신"| K1[("Kafka<br/>편집 이벤트 큐")]
  K1 --> CORE["본문 편집만 걸러<br/>브라우저로 전달,<br/>Redis에 최근 10분   편집 기록"]
  CORE -->|"SSE로 송신<br/>공 출력, 소리 재생"| UI["브라우저"]
  CORE --> COND{"속보 조건을<br/>채웠는가"}
  COND -->|"아니오<br/>공 출력, 소리 재생만"| END(["종료"])
  COND -->|"예<br/>속보 카드 생성"| UI
  COND -->|"예<br/>이력과 요약 요청 저장"| PG[("PostgreSQL")]
  PG -->|"1초마다 전달"| K2[("Kafka<br/>요약 작업 큐")]
  K2 --> SUM["요약 워커<br/>변경 내용 조회 후 LLM 요약"]
  SUM -->|"요약 내용 카드에 추가"| UI
```

SSE는 두 곳에서 씁니다. 위키백과 편집을 Wikimedia EventStreams에서 SSE로 받아 Kafka에 넣고, 처리한 결과(공, 소리, 속보 카드, 요약)는 다시 SSE로 브라우저에 보냅니다. 받는 쪽과 보내는 쪽 사이에 Kafka를 두어, 처리가 잠깐 늦어져도 위키백과와의 연결에는 영향이 없습니다.

### 설계 결정

- **헥사고날 아키텍처**: 속보 판정 로직(코어)을 Kafka, Redis, DB 같은 기술에서 떼어 냈습니다. 패키지 사이의 의존 방향은 ArchUnit 규칙 8개로 검사해, 규칙을 어기면 빌드가 실패합니다.
- **SSE 수신 (Wikimedia → 서버)**: 연결이 오류 없이 조용히 끊기는 경우를 잡으려고, 30초 동안 데이터가 없으면 다시 연결합니다. 재연결은 1초부터 최대 1분까지 지수 백오프로 시도하고, 마지막으로 발행한 위치(`Last-Event-ID`)부터 이어 받습니다.
- **SSE 송신 (서버 → 브라우저)**: 한 방향으로만 보내므로 WebSocket 대신 SSE를 씁니다. 브라우저 연결마다 대기열을 두어 응답을 읽지 않는 연결이 편집 처리를 막지 못하게 했고, 15초마다 하트비트를 보내 닫힌 연결을 정리합니다.
- **편집 집계 (Redis Lua)**: 최근 10분 편집을 기록하고, 오래된 기록을 지우고, 개수를 세는 일을 Lua 스크립트 하나로 묶어 한 번의 요청으로 처리합니다.
- **요약 요청 유실 방지 (트랜잭션 아웃박스)**: 속보 이력과 요약 요청을 한 트랜잭션으로 저장하고 릴레이가 1초마다 Kafka로 보내, 저장과 발행 사이에 앱이 죽어도 요약 요청이 사라지지 않습니다.
- **요약 작업 큐 분리**: 속보 판정이 LLM 응답을 기다리지 않도록 요약을 별도 Kafka 큐로 보냅니다. LLM 공급자는 응답에 30~60초가 걸리던 NVIDIA NIM에서 Groq로 바꿨습니다.
- **장애 격리**: Redis나 DB가 멈춰도 공과 소리는 계속 나가도록, 클라이언트 기본 대기 시간(Redis 60초, DB 연결 30초)을 100ms와 1초로 줄였습니다. Redis가 멈추면 속보 판정만, DB가 멈추면 이력 저장과 AI 요약만 건너뜁니다.
- **프롬프트 주입 방어**: 편집 요약과 본문은 누구나 쓸 수 있어, 무작위 경계 태그, 시스템 지시, 출력 검사, 미검증 표시를 겹쳐 두었습니다. 지시형 공격 10가지, 거짓 사실 3가지, 태그를 닫으려는 공격 2가지로 방어 전후를 비교했습니다.
- **공개 서비스 보호**: 로그인 없는 공개 배포를 가정해, 요약 재시도 요청은 속보 식별자만 받고 운영 정보(health, metrics)는 서버 자신만 보는 관리 포트(127.0.0.1:8081)에 둡니다. 실제 배포 때 앞단에서 막아야 할 것은 [docs의 한계 항목](docs/architecture.md#8-한계와-다음-단계)에 적었습니다.

Kafka 큐(토픽) 이름과 패키지 구조, 결정의 근거, 트러블슈팅, 알려진 한계는 [docs/architecture.md](docs/architecture.md)에 있습니다.

## 시작하기

필요한 것: JDK 21, Docker.

```bash
cp .env.example .env   # .env에 DB 비밀번호와 (선택) LLM API 키를 적습니다
docker compose up -d   # Redis, Kafka, PostgreSQL
./gradlew bootRun
```

`docker compose`는 Redis, Kafka, PostgreSQL 포트를 이 컴퓨터(127.0.0.1)에만 엽니다.

LLM 키(`LLM_API_KEY`)가 없으면 AI 요약 대신 편집 횟수 문구로 동작합니다. 요약은 OpenAI 호환 API를 쓰며 기본값은 Groq입니다. 다른 공급자는 `LLM_BASE_URL`과 `LLM_MODEL`로 바꿀 수 있습니다.

브라우저에서 http://localhost:8080 을 열고 화면을 한 번 클릭하면 소리가 납니다.

## 테스트

```bash
./gradlew unitTest   # Docker 없이 단위 테스트
./gradlew test       # Testcontainers로 Kafka, Redis, PostgreSQL을 띄우는 통합 테스트 포함
```

테스트는 단위 테스트, Kafka, Redis, PostgreSQL을 실제로 띄우는 Testcontainers 통합 테스트, 패키지 의존 방향을 검사하는 ArchUnit 구조 테스트로 나뉩니다. GitHub Actions가 main push와 pull request마다 전체 테스트를 실행하고, 문서만 바뀐 경우에는 건너뜁니다.

## 라이선스

- **코드**: MIT ([`LICENSE`](LICENSE))
- **사운드 샘플**: [Listen to Wikipedia](https://github.com/hatnote/listen-to-wikipedia) (Stephen LaPorte, Mahmoud Hashemi, BSD 3-Clause) 음원, 수정 없이 사용
  - 원 출처: [BitListen](https://github.com/lupine-dev/bitlisten) (Maximillian Laumeister, MIT)
  - 고지문: [`src/main/resources/static/sounds/LICENSE`](src/main/resources/static/sounds/LICENSE)
- **오디오 라이브러리**: [howler.js](https://github.com/goldfire/howler.js) (MIT)
- **편집 데이터**: [Wikimedia EventStreams](https://stream.wikimedia.org/), MediaWiki Action API. 위키백과 콘텐츠는 [CC BY-SA 4.0](https://creativecommons.org/licenses/by-sa/4.0/), 저작권은 각 기여자에게 있음
- **상표**: Wikipedia, Wikimedia는 Wikimedia Foundation의 상표. 이 프로젝트는 Wikimedia Foundation과 무관하며 후원이나 보증을 받지 않음
