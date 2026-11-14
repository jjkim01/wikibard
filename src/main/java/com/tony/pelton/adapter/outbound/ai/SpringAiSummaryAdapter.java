package com.tony.pelton.adapter.outbound.ai;

import com.tony.pelton.core.port.out.ArticleSummaryPort;
import com.tony.pelton.core.port.out.ArticleSummaryResult;
import com.tony.pelton.core.port.out.SummaryUnavailableException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.ai.chat.client.ChatClient;
import org.springframework.ai.chat.messages.SystemMessage;
import org.springframework.ai.chat.messages.UserMessage;
import org.springframework.ai.chat.prompt.Prompt;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpHeaders;
import org.springframework.stereotype.Component;
import org.springframework.util.StopWatch;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.util.HtmlUtils;
import org.springframework.web.util.UriComponentsBuilder;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * 위키미디어 리비전과 누적 diff를 모은 뒤 Spring AI로 두 줄 속보를 만든다.
 * 키가 없거나 재료를 모으지 못하면 빈 문자열을 돌려주고, 모델 호출이 실패하면 SummaryUnavailableException을 던진다.
 */
@Component
public class SpringAiSummaryAdapter implements ArticleSummaryPort {

	private static final Logger log = LoggerFactory.getLogger(SpringAiSummaryAdapter.class);

	static final String USER_AGENT = "Pelton/1.0 (contact: jjkim01@users.noreply.github.com)";

	static final String SYSTEM_PROMPT = "당신은 실시간 글로벌 속보 브리핑 데스크입니다. 주어진 위키백과 문서 제목, 최근 5분간 발생한 N회의 편집 코멘트 흐름, 그리고 첫 수정 대비 최종 누적 본문 변경점(Diff)을 종합 분석하세요. 지금 왜 전 세계 편집자들의 집중 수정이 일어났는지 그 핵심 원인과 전말을 담백한 한국어 2줄(줄바꿈 1회)로 요약하세요. 불필요한 서두나 결론은 생략하고 사실만 전달하세요.";

	private static final Duration CALL_TIMEOUT = Duration.ofSeconds(3);

	private static final int DIFF_LIMIT = 500;

	private static final Pattern ADDED_LINE = Pattern.compile(
			"class=\"[^\"]*diff-addedline[^\"]*\"[^>]*>(.*?)</td>",
			Pattern.DOTALL | Pattern.CASE_INSENSITIVE);

	private static final JsonMapper JSON = JsonMapper.builder().build();

	private final ChatClient chatClient;

	private final String apiKey;

	private final WebClient webClient;

	@Autowired
	public SpringAiSummaryAdapter(
			ObjectProvider<ChatClient.Builder> chatClientBuilder,
			@Value("${spring.ai.openai.api-key:}") String apiKey) {
		this(clientOf(chatClientBuilder), apiKey, defaultClient());
	}

	SpringAiSummaryAdapter(ChatClient chatClient, String apiKey, WebClient webClient) {
		this.chatClient = chatClient;
		this.apiKey = apiKey == null ? "" : apiKey.trim();
		this.webClient = webClient;
	}

	@Override
	public String summarize(String wiki, String title, long editCount, List<String> recentComments, String cumulativeDiffText) {
		return summarizeMeasured(wiki, title, editCount, recentComments, cumulativeDiffText).text();
	}

	@Override
	public ArticleSummaryResult summarizeMeasured(String wiki, String title, long editCount, List<String> recentComments, String cumulativeDiffText) {
		String traceId = UUID.randomUUID().toString().substring(0, 8);
		StopWatch watch = new StopWatch(traceId);
		try {
			if (apiKey.isBlank() || chatClient == null) {
				return new ArticleSummaryResult("", 0L);
			}
			List<String> comments = recentComments == null ? List.of() : recentComments;
			String diff = cumulativeDiffText == null ? "" : cumulativeDiffText;
			if (comments.isEmpty() || diff.isBlank()) {
				try {
					RevisionWindow window = fetchWindow(wiki, title, editCount, watch);
					if (window != null) {
						if (comments.isEmpty()) {
							comments = window.comments();
						}
						if (diff.isBlank()) {
							diff = window.diffText();
						}
					}
				}
				catch (RuntimeException ex) {
					stop(watch);
					log.warn("위키 재료를 모으지 못했습니다. wiki={} title={} cause={}", wiki, title, ex.toString());
					comments = List.of();
					diff = "";
				}
			}
			else {
				tick(watch, "fetch_revisions");
				tick(watch, "fetch_diff");
			}
			if (comments.isEmpty() && diff.isBlank()) {
				tick(watch, "llm_inference");
				return new ArticleSummaryResult("", watch.getTotalTimeMillis());
			}
			watch.start("llm_inference");
			try {
				String content = chatClient.prompt(new Prompt(List.of(
						new SystemMessage(SYSTEM_PROMPT),
						new UserMessage(userPrompt(wiki, title, editCount, comments, diff)))))
						.call()
						.content();
				watch.stop();
				return new ArticleSummaryResult(twoLines(content), watch.getTotalTimeMillis());
			}
			catch (RuntimeException ex) {
				stop(watch);
				log.warn("속보 요약을 만들지 못했습니다. wiki={} title={} cause={}", wiki, title, ex.toString());
				throw new SummaryUnavailableException(ex);
			}
		}
		finally {
			logPerf(traceId, wiki, title, watch);
		}
	}

	private String userPrompt(String wiki, String title, long editCount, List<String> comments, String diff) {
		return "문서: " + nullToEmpty(title) + " (" + nullToEmpty(wiki) + ")\n"
				+ "최근 5분간 급증한 수정 횟수: " + editCount + "회\n"
				+ "편집 코멘트 흐름:\n"
				+ String.join("\n", comments) + "\n"
				+ "누적 본문 변경 내용:\n"
				+ diff;
	}

	RevisionWindow fetchWindow(String wiki, String title, long editCount) {
		return fetchWindow(wiki, title, editCount, null);
	}

	private RevisionWindow fetchWindow(String wiki, String title, long editCount, StopWatch watch) {
		String host = hostOf(wiki);
		if (host == null || title == null || title.isBlank()) {
			tick(watch, "fetch_revisions");
			tick(watch, "fetch_diff");
			return null;
		}
		return fetchFrom("https://" + host, title, revisionLimit(editCount), watch);
	}

	RevisionWindow fetchFrom(String origin, String title, int limit) {
		return fetchFrom(origin, title, limit, null);
	}

	private RevisionWindow fetchFrom(String origin, String title, int limit, StopWatch watch) {
		start(watch, "fetch_revisions");
		JsonNode revisions;
		try {
			revisions = get(apiUri(origin, UriComponentsBuilder.newInstance()
					.queryParam("action", "query")
					.queryParam("prop", "revisions")
					.queryParam("titles", title)
					.queryParam("rvlimit", limit)
					.queryParam("rvprop", "ids|comment")
					.queryParam("rvdir", "older")
					.queryParam("format", "json")
					.queryParam("formatversion", "2")));
		}
		finally {
			stop(watch);
		}
		RevisionWindow ids = parseRevisions(revisions);
		start(watch, "fetch_diff");
		try {
			if (ids == null || ids.baseRevId() <= 0 || ids.latestRevId() <= 0 || ids.baseRevId() == ids.latestRevId()) {
				return ids;
			}
			JsonNode compare = get(apiUri(origin, UriComponentsBuilder.newInstance()
					.queryParam("action", "compare")
					.queryParam("fromrev", ids.baseRevId())
					.queryParam("torev", ids.latestRevId())
					.queryParam("format", "json")
					.queryParam("formatversion", "2")));
			String diff = plainAddedLines(compareText(compare));
			return new RevisionWindow(ids.latestRevId(), ids.baseRevId(), ids.comments(), diff);
		}
		finally {
			stop(watch);
		}
	}

	private void logPerf(String traceId, String wiki, String title, StopWatch watch) {
		stop(watch);
		long revisions = taskMillis(watch, "fetch_revisions");
		long diff = taskMillis(watch, "fetch_diff");
		long llm = taskMillis(watch, "llm_inference");
		long total = watch.getTotalTimeMillis();
		if (total >= 5_000L) {
			log.warn("[BURST-PERF] id={} wiki={} title={} total={}ms [revisions={}ms, diff={}ms, llm={}ms]",
					traceId, wiki, title, total, revisions, diff, llm);
		}
		else {
			log.info("[BURST-PERF] id={} wiki={} title={} total={}ms [revisions={}ms, diff={}ms, llm={}ms]",
					traceId, wiki, title, total, revisions, diff, llm);
		}
	}

	private static long taskMillis(StopWatch watch, String name) {
		long elapsed = 0L;
		for (StopWatch.TaskInfo task : watch.getTaskInfo()) {
			if (name.equals(task.getTaskName())) {
				elapsed += task.getTimeMillis();
			}
		}
		return elapsed;
	}

	private static void tick(StopWatch watch, String name) {
		start(watch, name);
		stop(watch);
	}

	private static void start(StopWatch watch, String name) {
		if (watch != null && !watch.isRunning()) {
			watch.start(name);
		}
	}

	private static void stop(StopWatch watch) {
		if (watch != null && watch.isRunning()) {
			watch.stop();
		}
	}

	private JsonNode get(URI uri) {
		try {
			String body = webClient.get()
					.uri(uri)
					.retrieve()
					.bodyToMono(String.class)
					.timeout(CALL_TIMEOUT)
					.block(CALL_TIMEOUT);
			if (body == null || body.isBlank()) {
				return null;
			}
			return JSON.readTree(body);
		}
		catch (RuntimeException ex) {
			log.warn("위키미디어 본문 변경을 가져오지 못했습니다. uri={} cause={}", uri, ex.toString());
			return null;
		}
	}

	private static URI apiUri(String origin, UriComponentsBuilder query) {
		return UriComponentsBuilder.fromUriString(origin + "/w/api.php")
				.queryParams(query.build().getQueryParams())
				.build()
				.encode()
				.toUri();
	}

	static int revisionLimit(long editCount) {
		long positive = Math.max(editCount, 1L);
		return (int) Math.min(positive, 50L);
	}

	static String hostOf(String wiki) {
		if (wiki == null || !wiki.endsWith("wiki") || wiki.length() <= 4) {
			return null;
		}
		return wiki.substring(0, wiki.length() - 4) + ".wikipedia.org";
	}

	static RevisionWindow parseRevisions(JsonNode root) {
		if (root == null || root.has("error")) {
			return null;
		}
		JsonNode pages = root.path("query").path("pages");
		if (!pages.isArray() || pages.isEmpty()) {
			return null;
		}
		JsonNode revisions = pages.get(0).path("revisions");
		if (!revisions.isArray() || revisions.isEmpty()) {
			return null;
		}
		long latest = revisions.get(0).path("revid").asLong(0L);
		JsonNode oldest = revisions.get(revisions.size() - 1);
		long base = oldest.path("parentid").asLong(0L);
		List<String> comments = new ArrayList<>();
		for (int i = revisions.size() - 1; i >= 0; i--) {
			JsonNode revision = revisions.get(i);
			if (revision.path("commenthidden").asBoolean(false)) {
				continue;
			}
			String comment = revision.path("comment").asString("");
			if (!comment.isBlank()) {
				comments.add(comment);
			}
		}
		return new RevisionWindow(latest, base, List.copyOf(comments), "");
	}

	static String compareText(JsonNode root) {
		if (root == null) {
			return "";
		}
		JsonNode compare = root.path("compare");
		String body = compare.path("body").asString("");
		if (!body.isBlank()) {
			return body;
		}
		return compare.path("*").asString("");
	}

	static String plainAddedLines(String html) {
		if (html == null || html.isBlank()) {
			return "";
		}
		Matcher matcher = ADDED_LINE.matcher(html);
		StringBuilder text = new StringBuilder();
		while (matcher.find()) {
			String plain = HtmlUtils.htmlUnescape(matcher.group(1).replaceAll("<[^>]+>", " "));
			plain = plain.replace('\u00A0', ' ').replaceAll("\\s+", " ").strip();
			if (plain.isEmpty()) {
				continue;
			}
			if (!text.isEmpty()) {
				text.append(' ');
			}
			text.append(plain);
			if (text.length() >= DIFF_LIMIT) {
				break;
			}
		}
		if (text.length() <= DIFF_LIMIT) {
			return text.toString();
		}
		return text.substring(0, DIFF_LIMIT);
	}

	static String twoLines(String content) {
		if (content == null || content.isBlank()) {
			return "";
		}
		List<String> kept = new ArrayList<>();
		for (String line : content.strip().split("\\R+")) {
			String trimmed = line.strip();
			if (trimmed.isEmpty()) {
				continue;
			}
			kept.add(trimmed);
			if (kept.size() == 2) {
				break;
			}
		}
		if (kept.isEmpty()) {
			return "";
		}
		if (kept.size() == 1) {
			return kept.get(0);
		}
		return kept.get(0) + "\n" + kept.get(1);
	}

	private static ChatClient clientOf(ObjectProvider<ChatClient.Builder> chatClientBuilder) {
		if (chatClientBuilder == null) {
			return null;
		}
		ChatClient.Builder builder = chatClientBuilder.getIfAvailable();
		return builder == null ? null : builder.build();
	}

	private static WebClient defaultClient() {
		return WebClient.builder()
				.defaultHeader(HttpHeaders.USER_AGENT, USER_AGENT)
				.codecs(configurer -> configurer.defaultCodecs().maxInMemorySize(2 * 1024 * 1024))
				.build();
	}

	private static String nullToEmpty(String value) {
		return value == null ? "" : value;
	}

	record RevisionWindow(long latestRevId, long baseRevId, List<String> comments, String diffText) {
	}

}
