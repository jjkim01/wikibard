package com.tony.wikibard.core.port.out;

import com.tony.wikibard.core.model.ArticleEdit;

/**
 * 처리한 편집 이벤트를 실시간 화면으로 흘려 보내는 아웃바운드 포트.
 */
public interface EditBroadcastPort {

	void broadcast(ArticleEdit event);

}
