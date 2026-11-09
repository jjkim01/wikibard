package com.tony.pelton.core.port.in;

import com.tony.pelton.core.model.WikimediaChangeEvent;

/**
 * 위키피디아 실시간 편집 스트림을 처리하는 인바운드 유스케이스.
 */
public interface WikimediaStreamUseCase {

	void process(WikimediaChangeEvent event);

}
