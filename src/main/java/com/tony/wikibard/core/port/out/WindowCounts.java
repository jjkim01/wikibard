package com.tony.wikibard.core.port.out;

/**
 * 한 번의 윈도우 관찰이 돌려주는 세 가지 건수.
 *
 * @param edits              봇을 포함한 전체 편집 수
 * @param uniqueHumanEditors 봇이 아닌 계정의 수. 봇 계정은 편집자로 세지 않는다
 * @param botEdits           봇 편집 수
 */
public record WindowCounts(long edits, long uniqueHumanEditors, long botEdits) {
}
