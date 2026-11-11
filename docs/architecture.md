# 펠톤 (Pelton) 아키텍처 안내서

> **기본 패키지**: `com.tony.pelton`  
> **기반 기술**: Spring Boot 4.1.2, Java 21, WebFlux, Kafka, Redis, Servlet SSE, Web Audio

---

## 1. 프로젝트 소개

펠톤(Pelton)은 폭포수의 높은 낙차와 수압을 회전 에너지로 변환하는 '펠톤 수차'에서 착안한 이름입니다.

전 세계 위키미디어 백과사전에서 쏟아지는 실시간 편집 스트림을 카프카로 완충하고, 레디스 슬라이딩 윈도우로 편집 가속도를 연산합니다. 이 엔진은 그 흐름을 직관적인 **실시간 앰비언트 사운드스케이프(BGM)** 와 속보 알림으로 바꿉니다. 봇 작업은 배경의 잔잔한 틱으로, 사람 편집은 차임으로, 폭증한 문서는 공 소리와 저음 브라스로 들립니다.

---

## 2. 핵심 데이터 소스 및 감지 규칙

단순 누적 수치가 아닌 **5분 슬라이딩 윈도우 내 가속도**를 측정합니다.

### 2.1 위키미디어 글로벌 실시간 스트림 (Wikimedia EventStreams)
- **엔드포인트**: `https://stream.wikimedia.org/v2/stream/recentchange`
- **대상**: 위키 식별자가 `wiki`로 끝나는 백과사전 본문(`namespace == 0`)의 `edit` / `new`. `wikidatawiki`와 `commonswiki`는 제외합니다.
- **1차 버스트 감지**: 같은 위키의 같은 문서에 최근 5분 내 편집 3회 이상, 고유 편집자 2명 이상일 때 속보로 포착합니다. 사람 편집이 한 건도 없으면 알림하지 않습니다.
- **글로벌 속보**: 같은 문서 제목이 5분 안에 서로 다른 위키 2곳 이상에서 잡히면 `[🚨 위키 글로벌 속보]`, 한 언어판이면 `[ℹ️ 위키 속보]`입니다.
- **쿨다운**: 같은 위키·문서 조합은 알림 후 5분 동안 다시 알리지 않습니다. 봇만 있는 구간은 쿨다운을 잡지 않습니다.

### 2.2 4단계 사운드 계층화 모델

브라우저 플레이어(`static/index.html`)는 SSE 이벤트를 네 층의 소리로 나눕니다.

| 단계 | 의미 | 소리 |
| --- | --- | --- |
| Level 0 | 봇 작업 (`bot == true`) | 잔잔한 미니 틱. A5(880Hz)의 짧고 작은 사인파로 빗소리 같은 백색소음을 만듭니다. |
| Level 1 | 사람 일반 편집 | 맑은 C 메이저 펜타토닉 피아노/차임 |
| Level 2 | 단일 언어 속보 (`local`) | 깊고 은은한 공(Gong) 소리 |
| Level 3 | 글로벌 속보 (`global`) | 묵직한 튜바/호른 저음 브라스 |

편집 이벤트는 필터를 통과한 즉시 `edit`로 흐르고, 속보는 코어가 알림을 낸 뒤 `burst`로 흐릅니다. 봇 작업은 Level 0으로만 들리고 속보 알림에는 오르지 않습니다.

---

## 3. 알림과 사운드스케이프

속보 문구는 코어가 조합합니다. 문서, 위키, 5분 편집 수, 사람/봇 횟수, 고유 편집자 수, 참여 언어 수, 마지막 편집자, 링크가 한 줄에 들어갑니다.

`ConsoleNotificationAdapter`는 그 줄을 콘솔에 남기고, 접두어로 레벨을 가른 뒤 `SoundscapeSseBroadcaster.broadcastBurst`를 호출합니다. 브라우저의 `EventSource`가 `edit`와 `burst`를 받아 위 4단계 소리를 재생합니다. 첫 사용자 클릭에서 `AudioContext`를 재개합니다.

---

## 4. 시스템 구조 (헥사고날 아키텍처)

외부 수집처나 재생 채널이 바뀌어도 비즈니스 코어는 영향받지 않습니다. 사운드스케이프는 어댑터에만 있습니다.

```text
               [ 인바운드 어댑터 (수집기) ]
             WikimediaSseAdapter (WebClient)
                          │
                          ▼
                    wiki-recentchange
                          │
                          ▼
               WikimediaKafkaConsumer
                 │                  │
                 │                  └─ broadcastEdit(wiki, title, user, bot)
                 ▼
             ┌─────────────────────────┐
             │       인바운드 포트     │
             │ (WikimediaStreamUseCase)│
             ├─────────────────────────┤
             │       도메인 코어       │  ← 5분 윈도우, 고유 편집자,
             │      (Core Domain)      │    사람 편집 여부, 글로벌 제목 판정
             ├─────────────────────────┤
             │      아웃바운드 포트    │
             │ (WindowStateStorePort / │
             │     NotificationPort)   │
             └─────────────────────────┘
                 │                  │
                 ▼                  ▼
        RedisWindowStateAdapter   ConsoleNotificationAdapter
                                        │
                                        └─ broadcastBurst(level, ...)
                                                   │
                                                   ▼
                                    SoundscapeSseBroadcaster
                                                   │
                          GET /api/stream/events   │
                                                   ▼
                              SoundscapeController → static/index.html
```

- **도메인 코어 (`core`)**: 순수 자바입니다. 스프링, 카프카, SSE에 의존하지 않습니다.
- **인바운드 어댑터 (`adapter/inbound`)**: `WikimediaSseAdapter`가 위키미디어 SSE를 카프카로 완충합니다. `WikimediaKafkaConsumer`가 본문 편집만 코어로 넘기고, 동시에 봇 여부를 실어 사운드스케이프로 보냅니다.
- **웹 어댑터 (`adapter/inbound/web`)**: `SoundscapeController`가 `GET /api/stream/events`로 `SseEmitter`를 엽니다.
- **아웃바운드 어댑터 (`adapter/outbound`)**:
  - **레디스 상태 저장소 (`RedisWindowStateAdapter`)**: ZSET으로 5분 윈도우를 계산합니다.
  - **알림 어댑터 (`ConsoleNotificationAdapter`)**: 콘솔 출력과 속보 SSE를 함께 담당합니다.
  - **사운드스케이프 (`SoundscapeSseBroadcaster`)**: 브라우저 `SseEmitter` 목록을 스레드 안전하게 유지하고 `edit` / `burst`를 보냅니다.
- **정적 플레이어 (`src/main/resources/static/index.html`)**: 외부 라이브러리 없이 Web Audio API로 4단계 소리를 재생합니다.

---

## 5. 데이터 파이프라인 흐름

1. **인입**: `WikimediaSseAdapter`가 WebClient로 SSE를 수신합니다.
2. **완충**: `wiki-recentchange` 토픽(파티션 3개)에 적재합니다.
3. **1차 필터링**: 컨슈머가 백과사전 본문(`namespace == 0`)의 `edit` / `new`만 남기고, 위키데이터와 커먼즈를 버립니다.
4. **사운드 분기**: 통과한 편집은 `bot` 플래그와 함께 `edit` 이벤트로 브라우저에 갑니다. 봇은 Level 0, 사람은 Level 1입니다.
5. **가속도 연산**: Redis ZSET으로 5분 내 편집 횟수(>=3)와 고유 편집자 수(>=2)를 계산합니다. 사람 편집이 없으면 여기서 끝납니다.
6. **속보 발송**: 조건을 만족하면 콘솔에 출력하고, 참여 언어 수에 따라 Level 2 또는 Level 3 `burst`를 브라우저에 보냅니다.

---

## 6. 패키지 구조

```text
com.tony.pelton
├── core                         # 순수 자바 비즈니스 로직
│   ├── model                    # WikimediaChangeEvent
│   ├── port/in                  # WikimediaStreamUseCase
│   ├── port/out                 # WindowStateStorePort, NotificationPort
│   └── service                  # WikimediaStreamService
├── adapter
│   ├── inbound                  # WikimediaSseAdapter, WikimediaKafkaConsumer, DTO
│   │   └── web                  # SoundscapeController
│   └── outbound                 # RedisWindowStateAdapter, ConsoleNotificationAdapter
│       └── sse                  # SoundscapeSseBroadcaster
└── config                       # CoreConfig, KafkaConfig

src/main/resources/static
└── index.html                   # 4단계 Web Audio 사운드스케이프 플레이어
```

---

## 7. 크레딧 및 참고 (Credits)

사운드스케이프의 첼레스타, 클라비코드, 오케스트라 현악 스웰 샘플(`src/main/resources/static/sounds/`)은 아래 작품을 그대로 사용합니다. 고지 전문은 같은 디렉터리의 `LICENSE`에 있습니다.

- **Listen to Wikipedia** (BSD 3-Clause). Copyright (c) 2013, Stephen LaPorte and Mahmoud Hashemi. https://github.com/hatnote/listen-to-wikipedia
- **BitListen** (Listen to Bitcoin, MIT). Copyright (c) 2013 Maximillian Laumeister. https://github.com/MaxLaumeister/Listen-To-Bitcoin

기여자 이름으로 펠톤을 홍보하거나 보증을 암시하지 않습니다.

---
*작성자: jjkim01*
