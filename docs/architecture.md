# 펠톤 (Pelton) 아키텍처 안내서

> **기본 패키지**: `com.tony.pelton`  
> **기반 기술**: Spring Boot 4.1.2, Java 21, WebFlux, Kafka, Redis, Spring AI

---

## 1. 프로젝트 소개

펠톤(Pelton)은 폭포수의 높은 낙차와 수압을 회전 에너지로 변환하는 '펠톤 수차'에서 착안한 이름입니다.

전 세계 위키미디어 재단 산하 백과사전에서 초당 수백 건씩 쏟아지는 실시간 이벤트 스트림(SSE)을 카프카로 완충하고, 레디스 슬라이딩 윈도우로 편집 가속도를 연산하여, 전 세계적 속보와 이슈를 포착한 뒤 Spring AI로 자동 요약해 전달하는 실시간 스트리밍 분석 엔진입니다.

---

## 2. 핵심 데이터 소스 및 감지 규칙

단순 누적 수치가 아닌 **'5분 슬라이딩 윈도우 내 가속도(Velocity)'**를 측정합니다.  
모든 기준 수치는 설정 파일(`application.properties`)을 통해 조정할 수 있습니다.

### 2.1 위키미디어 글로벌 실시간 스트림 (Wikimedia EventStreams)
- **엔드포인트**: `https://stream.wikimedia.org/v2/stream/recentchange`
- **대상**: 전 세계 300여 개 언어판(en, ko, ja, fr, de 등) 위키백과 본문(`namespace == 0`)의 실시간 편집(`edit`) 및 생성(`new`) 이벤트
- **1차 버스트 감지**: 동일 문서에 대해 최근 5분 내 고유 편집자 2인 이상, 3회 이상 수정 발생 시 속보성 이벤트로 포착
- **2차 글로벌 교차 폭증 감지 (Cross-lingual Co-occurrence)**: 단일 언어판의 로컬 노이즈를 거르고 글로벌 대형 이슈를 선별하기 위해, 동일한 위키데이터 항목(Q-ID) 또는 연관 주제가 5분 내 2개 이상의 서로 다른 언어 위키판에서 동시 폭증할 때 '글로벌 대형 속보'로 최종 확정
- **노이즈 방어 및 쿨다운**: 동일 문서 재알림 도배를 막기 위한 5분 쿨다운 락(`tryAcquireCooldown`) 적용 및 봇/인간 편집 비율 통계 제공

---

## 3. 데이터 가공 및 요약 (Spring AI)

1차 파이프라인 관통 후, 감지된 속보의 배경 맥락을 추출하기 위해 아웃바운드 어댑터로 결합합니다.

### 3.1 변경 맥락 추출 (Revisions API)
- 속보로 판정된 문서에 대해 위키미디어 API를 호출하여 최근 편집 요약(comment) 및 변경 diff 텍스트를 수집합니다.

### 3.2 핵심 맥락 한국어 2줄 요약
- 원문이 외국어(영어, 프랑스어, 태국어 등)이더라도, Spring AI(LLM)를 통해 "왜 지금 전 세계에서 이 문서가 동시 수정되고 있는지" 핵심 원인과 쟁점을 한국어 2줄로 요약하여 알림 포트에 전달합니다.

---

## 4. 시스템 구조 (헥사고날 아키텍처)

외부 수집처나 알림 발송 채널이 바뀌더라도 비즈니스 코어 로직이 영향받지 않도록 포트와 어댑터 구조를 철저히 유지합니다.

```text
               [ 인바운드 어댑터 (수집기) ]
             WikimediaSseAdapter (WebClient)
                          │
                          ▼
             ┌─────────────────────────┐
             │       인바운드 포트     │
             │ (WikimediaStreamUseCase)│
             ├─────────────────────────┤
             │       도메인 코어       │  ← 5분 윈도우 규칙, 고유 편집자 판정,
             │      (Core Domain)      │    글로벌 교차 버스트 판정
             ├─────────────────────────┤
             │      아웃바운드 포트    │
             │ (WindowStateStorePort / │
             │     NotificationPort)   │
             └─────────────────────────┘
                          │
                          ▼
               [ 아웃바운드 어댑터 (인프라) ]
    카프카 전송 / 레디스 ZSET 저장소 / Spring AI 요약기 / 텔레그램 알림
```

- **도메인 코어 (`core`)**: 순수 자바로 작성된 영역으로 스프링 프레임워크에 종속되지 않습니다. 윈도우 가속도와 버스트 조건을 판정합니다.
- **인바운드 어댑터 (`adapter/inbound`)**: 위키미디어 SSE 소켓을 유지하며 JSON 이벤트를 도메인 모델로 정제하여 카프카로 완충합니다.
- **아웃바운드 어댑터 (`adapter/outbound`)**:
  - **카프카 프로듀서/컨슈머**: 대량 트래픽의 스파이크 완충 및 파티션별 순서 보장.
  - **레디스 상태 저장소 (`RedisWindowStateAdapter`)**: Active/Passive Eviction이 적용된 ZSET으로 5분 윈도우 계산.
  - **Spring AI 어댑터**: 위키 diff를 기반으로 LLM 2줄 요약 생성.
  - **알림 어댑터**: 콘솔 및 텔레그램으로 최종 가공된 속보 전달.

---

## 5. 데이터 파이프라인 흐름

1. **인입**: `WikimediaSseAdapter`가 Netty 기반 WebClient로 SSE 스트림을 수신합니다.
2. **완충**: Netty I/O 스레드 블로킹을 방지하기 위해 `wiki-recentchange` 토픽(파티션 3개)에 비동기 적재합니다.
3. **1차 필터링**: 카프카 컨슈머에서 백과사전 본문(`namespace == 0`) 및 `edit/new` 이벤트만 선별합니다.
4. **가속도 연산**: Redis ZSET을 통해 5분 내 고유 편집자 수(>=2)와 편집 횟수(>=3)를 초고속으로 계산합니다.
5. **2차 AI 요약 및 발송**: 선별된 글로벌 속보를 Spring AI로 2줄 요약한 뒤 알림 포트로 전송합니다.

---

## 6. 패키지 구조

```text
com.tony.pelton
├── core                    # 순수 자바 비즈니스 로직
│   ├── model               # WikimediaRecentChange 등 도메인 레코드
│   ├── port/in             # WikimediaStreamUseCase
│   ├── port/out            # WindowStateStorePort, NotificationPort
│   └── service             # WikimediaStreamService
├── adapter
│   ├── inbound             # WikimediaSseAdapter, WikimediaKafkaConsumer, DTO
│   └── outbound            # RedisWindowStateAdapter, KafkaProducer, Spring AI, Telegram
└── config                  # CoreConfig, KafkaConfig, WebClientConfig
```

---
*작성자: jjkim01*
