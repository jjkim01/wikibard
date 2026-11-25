package com.tony.wikibard.core.port.in;

import com.tony.wikibard.core.model.ArticleEdit;

/**
 * 문서 편집 한 건을 받아 편집 급증(버스트)인지 판정하는 인바운드 유스케이스.
 */
public interface DetectEditBurstUseCase {

	void detect(ArticleEdit edit);

}
