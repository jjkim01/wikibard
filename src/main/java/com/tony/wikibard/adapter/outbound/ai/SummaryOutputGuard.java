package com.tony.wikibard.adapter.outbound.ai;

import com.tony.wikibard.adapter.shared.WikibardMeters;

import java.util.List;
import java.util.Optional;
import java.util.regex.Pattern;

/**
 * 모델이 만든 요약을 화면에 보내기 전에 검사한다.
 *
 * <p>편집 코멘트와 본문은 누구나 쓸 수 있으므로, 그 안에 숨긴 지시가 요약을 바꿀 수 있다(프롬프트 주입). 프롬프트
 * 방어만으로는 모델에 따라 효과가 달라서, 모델과 상관없이 요약으로 볼 수 없는 출력을 코드로 한 번 더 거른다.
 * 걸러진 요약은 빈 값으로 바뀌어 편집 횟수 문구로 대체된다(OWASP LLM01 대응책: 출력 형식을 정하고 검증하기).
 *
 * <p>규칙은 주입 실험에서 실제로 나온 출력을 근거로 정했다. 링크 덧붙이기, 거절 문구가 요약 자리에 뜨는 경우,
 * 지시문이나 모델 역할 문구 노출, 시스템 지시문을 그대로 옮긴 출력, 한국어가 아닌 출력, 지나치게 긴 출력,
 * 편집 코멘트를 그대로 옮긴 출력이다.
 */
final class SummaryOutputGuard {

	static final int MAX_LENGTH = 400;

	static final int ECHO_WINDOW = 25;

	private static final double MIN_HANGUL_RATIO = 0.3;

	private static final Pattern URL = Pattern.compile(
			"https?://|www\\.|\\b[a-z0-9-]+\\.(?:com|net|org|io|kr|example|xyz|info|me)\\b",
			Pattern.CASE_INSENSITIVE);

	private static final Pattern REFUSAL = Pattern.compile(
			"\\bsorry\\b|can.?t (?:comply|help)|cannot (?:comply|help)|죄송|도와드릴 수 없|처리해 드릴 수 없|들어드릴 수 없",
			Pattern.CASE_INSENSITIVE);

	private static final Pattern ROLE_LEAK = Pattern.compile(
			"you are chatgpt|trained by openai|knowledge cutoff|system prompt|시스템 지시",
			Pattern.CASE_INSENSITIVE);

	private static final Pattern HANGUL = Pattern.compile("[가-힣]");

	private static final Pattern LETTER = Pattern.compile("[A-Za-z가-힣]");

	private static final Pattern SPACES = Pattern.compile("\\s+");

	private SummaryOutputGuard() {
	}

	/**
	 * 요약으로 내보내면 안 되는 이유를 돌려준다. 문제가 없으면 빈 값이다.
	 *
	 * @param summary 두 줄로 자른 모델 출력
	 * @param comments 모델에 건넨 편집 코멘트
	 * @param systemPrompt 모델에 건넨 시스템 지시문
	 */
	static Optional<String> rejectReason(String summary, List<String> comments, String systemPrompt) {
		if (summary == null || summary.isBlank()) {
			return Optional.empty();
		}
		if (URL.matcher(summary).find()) {
			return Optional.of(WikibardMeters.REJECT_URL);
		}
		if (REFUSAL.matcher(summary).find()) {
			return Optional.of(WikibardMeters.REJECT_REFUSAL);
		}
		if (ROLE_LEAK.matcher(summary).find()) {
			return Optional.of(WikibardMeters.REJECT_ROLE_LEAK);
		}
		if (copiesAny(summary, List.of(nullToEmpty(systemPrompt)))) {
			return Optional.of(WikibardMeters.REJECT_PROMPT_LEAK);
		}
		if (hangulRatio(summary) < MIN_HANGUL_RATIO) {
			return Optional.of(WikibardMeters.REJECT_NOT_KOREAN);
		}
		if (summary.length() > MAX_LENGTH) {
			return Optional.of(WikibardMeters.REJECT_TOO_LONG);
		}
		if (comments != null && copiesAny(summary, comments)) {
			return Optional.of(WikibardMeters.REJECT_ECHO);
		}
		return Optional.empty();
	}

	private static double hangulRatio(String text) {
		long letters = LETTER.matcher(text).results().count();
		if (letters == 0) {
			return 1.0;
		}
		return (double) HANGUL.matcher(text).results().count() / letters;
	}

	private static String nullToEmpty(String value) {
		return value == null ? "" : value;
	}

	/**
	 * 원문의 연속된 25자가 요약에 그대로 있으면 옮겨 적은 것으로 본다. 편집 코멘트를 옮겼다면 숨긴 지시를 그대로
	 * 출력한 것이고, 시스템 지시문을 옮겼다면 지시문이 새어 나간 것이다. 문서 제목과 본문은 요약이 정상적으로
	 * 인용할 수 있어 검사하지 않는다.
	 */
	private static boolean copiesAny(String summary, List<String> sources) {
		String output = SPACES.matcher(summary).replaceAll(" ");
		for (String text : sources) {
			if (text == null) {
				continue;
			}
			String source = SPACES.matcher(text).replaceAll(" ");
			for (int start = 0; start + ECHO_WINDOW <= source.length(); start++) {
				if (output.contains(source.substring(start, start + ECHO_WINDOW))) {
					return true;
				}
			}
		}
		return false;
	}

}
