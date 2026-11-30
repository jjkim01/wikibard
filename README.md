# Wikibard

위키백과의 실시간 편집 내용을 소리로 변환해 들려주고, 짧은 시간에 편집이 몰린 문서는 LLM이 간단히 요약해 알려 주는 서비스입니다.

## 주요 기술

Java 21, Spring Boot 4.1, Kafka, Redis, PostgreSQL, Spring AI(OpenAI 호환 LLM, 기본 Groq), SSE(Server-Sent Events)

## 주요 기능

- **공 흐름 출력**: 본문 편집이 들어올 때마다 왼쪽에서 오른쪽으로 공이 흘러갑니다. 사람에 의한 편집은 노란공, 봇에 의한 편집은 회색 작은공, 속보가 감지되면 파란 큰 공으로 보여줍니다.
- **소리 재생**: 본문 편집이 들어올 때마다 소리가 재생됩니다. 사람에 의한 편집은 맑은 종소리, 봇에 의한 편집은 가볍게 튕기는 건반 소리입니다. 속보가 감지되면 현악 소리가 길게 울립니다. 아이디어와 음원은 [Listen to Wikipedia](https://github.com/hatnote/listen-to-wikipedia)에서 빌려 왔습니다.
  - 문서의 수정 바이트 수를 받아서, 수정된 내용이 많을수록 낮은 음으로 울립니다.
- **속보 감지**: 같은 문서를 10분 안에 2명 이상의 사람이 3번 이상 편집하면 속보로 보고, 편집 내용을 카드 형태로 브라우저에 보여줍니다.
  - 봇에 의한 편집은 세지 않습니다.
  - 한 번 카드로 띄운 문서는 10분 동안 다시 띄우지 않습니다.
- **편집 내용 요약**: 감지된 문서의 최근 변경 내용을 LLM이 두 줄로 요약해 카드에 보여줍니다. 카드가 뜨고 약 2초 뒤에 요약이 채워집니다.
  - 요약에 실패하면 통계 문구가 남고, 카드의 [재시도] 버튼으로 다시 요청할 수 있습니다.

## 아키텍처

```mermaid
flowchart TD
  WM["위키백과<br/>편집 스트림"] -->|"SSE로 수신"| K1[("Kafka<br/>편집 이벤트 큐")]
  K1 --> CORE["본문 편집만 걸러<br/>브라우저로 전달,<br/>Redis에 최근 10분   편집 기록"]
  CORE -->|"SSE로 전송<br/>공 출력, 소리 재생"| UI["브라우저"]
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

- **편집 내용 요약 큐 분리**: LLM 호출은 외부 네트워크와 모델 연산을 거치므로 내부 통신보다 오래 걸리고 처리 시간이 외부 서비스에 좌우됩니다. 그래서 편집 내용 요약 작업은 별도 큐로 분리해 속보 판정이 지연되지 않게 했습니다. 설계 초기엔 LLM 호출 공급자로 NVIDIA NIM을 사용했는데, 응답을 받기까지 30~60초가 걸리거나 타임아웃으로 실패했습니다. 이 부분을 개선하기 위해 구간별 측정 로그로 지연이 LLM 호출 구간에 몰려 있는 것을 확인했고, 공급자를 NVIDIA NIM에서 Groq로 바꾼 뒤에는 38번 호출이 모두 2초 안에 응답했고, 응답 시간의 중앙값은 1.12초로 응답 성공률과 처리 시간이 크게 개선되었습니다.
- **Redis Lua 윈도우**: 최근 10분 편집은 Redis에 문서, 봇, 편집자 3개의 목록으로 기록합니다. 편집이 들어올 때마다 세 목록에 기록하고, 10분 지난 기록을 지우고, 개수를 셉니다. 이 작업을 Lua 스크립트 하나로 묶어 Redis에 한 번만 요청하고, 처리하는 동안 다른 편집이 끼어들지 않게 했습니다.
- **트랜잭션 아웃박스**: 속보 이력과 요약 요청은 트랜잭션 아웃박스로 한 번에 저장하므로, 저장과 발행 사이에 앱이 죽어도 요약 요청이 사라지지 않습니다. 그 대가로 DB가 죽어 있는 동안 생긴 속보는 이력도 요약도 남지 않습니다. 이 서비스에서는 위키 편집의 흐름과 그 편집의 의미를 제공하는 것을 속보 감지 자체보다 중요하게 생각했습니다.
- **DB 장애 격리**: DB가 죽어도 편집 처리가 멈추지 않도록, DB 연결은 1초까지만 기다립니다. 이력 저장은 실패하면 기록만 하고 넘어가게 만들었지만, DB를 실제로 멈춰 보니 커넥션 풀(HikariCP)이 연결을 기다리는 기본 시간 30초 동안 편집 처리 전체가 멈췄습니다. 정상 상태에서는 연결을 받는 데 평균 2ms, 길어도 7ms가 걸리므로(로컬 10분 실행, 594회) 1초 안에 연결을 못 받으면 DB 장애로 보고 포기합니다. 이 동작은 DB를 실제로 멈추는 테스트로 확인합니다.
- **SSE 수신과 전송**: 위키백과 편집은 Wikimedia EventStreams의 SSE로 받습니다. 연결이 끊기면 1초부터 최대 1분까지 간격을 늘려 다시 연결하고, 마지막으로 받은 이벤트 다음부터 이어 받습니다. 오류 없이 조용히 끊기는 경우도 잡도록 30초 동안 아무것도 오지 않으면 다시 연결합니다. 브라우저에도 서버에서 한 방향으로만 보내므로 WebSocket 대신 SSE를 씁니다. 브라우저 연결마다 대기열을 두어, 응답을 읽지 않는 연결이 있어도 편집 처리가 멈추지 않게 했습니다. 동시 연결 수와 연결 시간에는 상한을 두고, 15초마다 연결 확인용 주석을 보냅니다.
- **요약 재시도 보호**: 재시도 요청은 속보 식별자만 받고, 위키와 제목은 저장된 이력에서 꺼내 씁니다. 요약이 실패한 속보만, 정해진 횟수까지, 동시에 여러 번 눌러도 한 번만 받습니다. 로그인 없는 공개 API라 같은 IP의 재시도는 1분에 10번까지만 받습니다. 운영 정보(health, metrics)는 서비스 포트와 분리해 서버 자신만 볼 수 있는 관리 포트(127.0.0.1:8081)에 둡니다.
- **헥사고날 아키텍처**: 속보 판정 로직(코어)을 가운데 두고 Kafka, Redis, DB 같은 기술은 바깥의 어댑터로 분리했습니다. 패키지 사이의 의존 방향은 ArchUnit 규칙 8개로 검사해 규칙을 어기면 빌드가 실패합니다.

토픽 이름과 패키지 구조, 결정의 근거, 트러블슈팅, 알려진 한계는 [docs/architecture.md](docs/architecture.md)에 있습니다.

## 시작하기

필요한 것: JDK 21, Docker.

```bash
cp .env.example .env   # .env에 DB 비밀번호와 (선택) LLM API 키를 적습니다
docker compose up -d   # Redis, Kafka, PostgreSQL
./gradlew bootRun
```

`docker compose`는 Redis, Kafka, PostgreSQL 포트를 이 컴퓨터(127.0.0.1)에만 엽니다.

LLM 키(`LLM_API_KEY`)가 없으면 AI 요약 대신 통계 문구로 동작합니다. 요약은 OpenAI 호환 API를 쓰며 기본값은 Groq입니다. 다른 공급자는 `LLM_BASE_URL`과 `LLM_MODEL`로 바꿀 수 있습니다.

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
