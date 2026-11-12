package com.tony.pelton.config;

import com.tony.pelton.core.port.in.WikimediaStreamUseCase;
import com.tony.pelton.core.port.out.ArticleSummaryPort;
import com.tony.pelton.core.port.out.NotificationPort;
import com.tony.pelton.core.port.out.WindowStateStorePort;
import com.tony.pelton.core.service.WikimediaStreamService;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

import java.util.concurrent.Executor;

@Configuration
public class CoreConfig {

	@Bean(name = "peltonAsyncExecutor")
	public ThreadPoolTaskExecutor peltonAsyncExecutor() {
		ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
		executor.setCorePoolSize(4);
		executor.setMaxPoolSize(8);
		executor.setQueueCapacity(20);
		executor.setThreadNamePrefix("pelton-async-");
		executor.setWaitForTasksToCompleteOnShutdown(true);
		executor.setAwaitTerminationSeconds(10);
		executor.initialize();
		return executor;
	}

	@Bean(name = "wikimediaStreamUseCase")
	public WikimediaStreamUseCase wikimediaStreamUseCase(
			WindowStateStorePort windowStateStorePort,
			NotificationPort notificationPort,
			ArticleSummaryPort articleSummaryPort,
			@Qualifier("peltonAsyncExecutor") Executor peltonAsyncExecutor) {
		return new WikimediaStreamService(windowStateStorePort, notificationPort, articleSummaryPort, peltonAsyncExecutor);
	}

}
