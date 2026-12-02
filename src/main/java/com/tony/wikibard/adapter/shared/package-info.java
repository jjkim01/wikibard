/**
 * 인바운드와 아웃바운드 어댑터가 함께 쓰는 어댑터 쪽 공용 코드. 브라우저 SSE 접속자 명단(구독은 web, 전송은 sse)과
 * Micrometer 지표 이름(요약 결과는 요약 작업 큐를 읽는 kafka 어댑터와 발행 어댑터가 함께 기록)이 있다.
 * 코어는 이 패키지를 모르고, 이 패키지는 인바운드나 아웃바운드 어댑터에 의존하지 않는다.
 */
package com.tony.wikibard.adapter.shared;
