package com.tony.wikibard.core.port.out;

/**
 * 한 번의 윈도우 관찰이 돌려주는 네 가지 건수.
 */
public record WindowCounts(long edits, long uniqueUsers, long botEdits, long activeWikis) {
}
