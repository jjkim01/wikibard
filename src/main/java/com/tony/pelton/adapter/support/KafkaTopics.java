package com.tony.pelton.adapter.support;

/**
 * 어댑터가 공유하는 Kafka 토픽 이름.
 */
public final class KafkaTopics {

	public static final String WIKI_RECENTCHANGE_TOPIC = "wiki-recentchange";

	public static final String BURST_SUMMARY_TOPIC = "wiki-burst-summary";

	public static final String WIKI_RECENTCHANGE_DLT = WIKI_RECENTCHANGE_TOPIC + ".DLT";

	public static final String BURST_SUMMARY_DLT = BURST_SUMMARY_TOPIC + ".DLT";

	private KafkaTopics() {
	}

}
