package com.tony.pelton.core.port.in;

import com.tony.pelton.core.model.HackerNewsStory;

/**
 * 해커뉴스 스토리의 점수 급등을 판정하는 인바운드 유스케이스.
 */
public interface HackerNewsTrendUseCase {

	void process(HackerNewsStory story);

}
