package com.tony.wikibard.core.model;

/**
 * 카드에 먼저 올리고 요약이 실패하면 남기는 편집 횟수 문구.
 */
public final class BurstStats {

	private BurstStats() {
	}

	public static String format(long edits, long humanEdits, long humanEditors) {
		return "최근 10분 %d회 · 사람 %d · 고유 편집자 %d".formatted(edits, humanEdits, humanEditors);
	}

}
