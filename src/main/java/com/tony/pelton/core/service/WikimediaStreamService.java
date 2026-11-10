package com.tony.pelton.core.service;

import com.tony.pelton.core.model.WikimediaChangeEvent;
import com.tony.pelton.core.port.in.WikimediaStreamUseCase;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 위키피디아 실시간 편집 스트림의 워킹 스켈레톤.
 * 수신 이벤트의 주요 필드를 로그로 남긴다.
 */
public final class WikimediaStreamService implements WikimediaStreamUseCase {

	private static final Logger log = LoggerFactory.getLogger(WikimediaStreamService.class);

	@Override
	public void process(WikimediaChangeEvent event) {
		log.info("위키피디아 편집 수신: wiki={}, title={}, user={}, bot={}",
				event.wiki(), event.title(), event.user(), event.bot());
	}

}
