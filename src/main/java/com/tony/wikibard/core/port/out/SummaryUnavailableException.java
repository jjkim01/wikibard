package com.tony.wikibard.core.port.out;

/**
 * 모델 호출이 실패해 요약을 만들지 못했을 때 던진다.
 * 설정상 요약을 끄거나 요약할 재료가 없는 정상 결과는 이 예외가 아니다.
 */
public class SummaryUnavailableException extends RuntimeException {

	public SummaryUnavailableException(Throwable cause) {
		super(cause);
	}

}
