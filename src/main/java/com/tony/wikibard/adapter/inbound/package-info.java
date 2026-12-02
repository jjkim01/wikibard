/**
 * 바깥에서 안으로 들어오는 어댑터. 외부 입력을 코어 모델로 바꿔 인바운드 포트를 호출한다.
 * 하위 패키지 이름은 입력 기술이며, kafka(Kafka 큐를 읽는 리스너), wikimedia(외부 스트림 수집), web(브라우저 요청)이 있다.
 */
package com.tony.wikibard.adapter.inbound;
