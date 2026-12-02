package com.tony.wikibard.config;

import io.lettuce.core.ClientOptions.DisconnectedBehavior;
import org.springframework.boot.data.redis.autoconfigure.LettuceClientOptionsBuilderCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Redis가 죽으면 명령을 바로 실패시킨다.
 *
 * <p>Lettuce는 연결이 끊긴 동안 명령을 버퍼에 쌓아 두고 다시 연결되기를 기다린다. 판정은 Kafka 편집 이벤트 큐
 * (wiki-recentchange)의 메시지를 처리하는 도중에 일어나므로 이 대기가 그대로 큐 처리의 정지가 된다. 끊긴 동안에는 명령을 거절하게 하고, 연결은 살아 있지만 응답이 없는
 * 경우는 {@code spring.data.redis.timeout}이 막는다. Spring Boot가 만드는 나머지 클라이언트 옵션은 그대로 둔다.
 */
@Configuration
public class RedisClientConfig {

	@Bean
	LettuceClientOptionsBuilderCustomizer rejectCommandsWhileDisconnected() {
		return builder -> builder.disconnectedBehavior(DisconnectedBehavior.REJECT_COMMANDS);
	}

}
