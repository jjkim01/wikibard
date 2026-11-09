package com.tony.pelton.core.port.in;

import com.tony.pelton.core.model.GitHubRepository;

/**
 * 깃허브 저장소의 스타 급증을 판정하는 인바운드 유스케이스.
 */
public interface GitHubTrendUseCase {

	void process(GitHubRepository repository);

}
