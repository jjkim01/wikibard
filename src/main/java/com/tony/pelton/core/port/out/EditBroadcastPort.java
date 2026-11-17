package com.tony.pelton.core.port.out;

import com.tony.pelton.core.model.WikimediaChangeEvent;

/**
 * 처리한 편집 이벤트를 실시간 화면으로 흘려 보내는 아웃바운드 포트.
 */
public interface EditBroadcastPort {

	void broadcast(WikimediaChangeEvent event);

}
