package org.ndexbio;

import static org.easymock.EasyMock.anyObject;
import static org.easymock.EasyMock.eq;
import static org.easymock.EasyMock.expect;
import static org.easymock.EasyMock.expectLastCall;
import static org.easymock.EasyMock.getCurrentArguments;
import static org.easymock.EasyMock.mock;
import static org.easymock.EasyMock.replay;
import static org.easymock.EasyMock.verify;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeFalse;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.SolrServerException;
import org.apache.solr.client.solrj.impl.BaseHttpSolrClient.RemoteSolrException;
import org.apache.solr.client.solrj.impl.HttpSolrClientBase;
import org.apache.solr.client.solrj.response.QueryResponse;
import org.apache.solr.common.SolrDocument;
import org.apache.solr.common.SolrDocumentList;
import org.apache.solr.common.params.CommonParams;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.common.util.NamedList;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.ndexbio.cx2.aspect.element.core.Cx2Network;
import org.ndexbio.cx2.aspect.element.core.CxNode;
import org.ndexbio.cx2.io.CXReader;
import org.ndexbio.cx2.io.CXWriter;
import org.ndexbio.cxio.util.CxConstants;
import org.ndexbio.model.object.SimplePathQuery;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectReader;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;

/**
 * Calls the REST endpoints over HTTP on the embedded Jetty server, so that the path from
 * the request to the result streamed by the writer threads is covered as a client sees it.
 * What a query selects from a network is covered in detail by {@link NetworkQueryManagerTest}.
 *
 * No external service is needed: the server listens on a free port, the networks are
 * the fixtures in src/test/resources and Solr is replaced by {@link #openFakeSolrIndex(String)}.
 */
@Timeout(60)
public class MessageResourceTests {

	/** The network used by {@link NetworkQueryManagerTest}. It has 6 nodes and 8 edges, in CX1 and CX2. */
	private static final String NETWORK_ID = NetworkQueryManagerTest.NETWORK_ID.toString();

	/** A copy of {@link #NETWORK_ID} in which the files of the nodes aspects end in the middle of the list of nodes. */
	private static final String TRUNCATED_NODES_NETWORK_ID = "0b0b0b0b-0000-4000-8000-000000000001";

	/** A copy of {@link #NETWORK_ID} in which the files of the nodes aspects are not JSON. */
	private static final String UNPARSABLE_NODES_NETWORK_ID = "0b0b0b0b-0000-4000-8000-000000000002";

	/** Networks with the nodes and edges of {@link #NETWORK_ID}, in CX2 only, whose nodes have no attributes. */
	private static final String NO_NODE_DECLARATIONS_NETWORK_ID = NetworkQueryManagerTest.NO_NODE_DECLARATIONS_NETWORK_ID.toString();
	private static final String NO_DECLARATIONS_NETWORK_ID = NetworkQueryManagerTest.NO_DECLARATIONS_NETWORK_ID.toString();

	/** A well formed id that no network has. */
	private static final String UNKNOWN_NETWORK_ID = "0b0b0b0b-0000-4000-8000-000000000003";

	/**
	 * Copies of {@link #NETWORK_ID} in which the CX2 file of an aspect that a result takes over as it is stored
	 * is damaged. The name tells which aspect, and what is wrong with its file.
	 */
	private static final String TRUNCATED_VISUAL_EDITOR_PROPERTIES_NETWORK_ID = "0b0b0b0b-0000-4000-8000-000000000004";
	private static final String TRUNCATED_FILTER_WIDGETS_NETWORK_ID = "0b0b0b0b-0000-4000-8000-000000000005";
	private static final String FILTER_WIDGETS_NOT_A_LIST_NETWORK_ID = "0b0b0b0b-0000-4000-8000-000000000006";
	private static final String UNREADABLE_FILTER_WIDGETS_NETWORK_ID = "0b0b0b0b-0000-4000-8000-000000000007";
	private static final String FILTER_WIDGETS_LINK_TO_NOTHING_NETWORK_ID = "0b0b0b0b-0000-4000-8000-000000000008";
	private static final String UTF16_FILTER_WIDGETS_NETWORK_ID = "0b0b0b0b-0000-4000-8000-00000000000a";
	private static final String UTF16_VISUAL_EDITOR_PROPERTIES_NETWORK_ID = "0b0b0b0b-0000-4000-8000-00000000000b";

	/** A copy of {@link #NETWORK_ID} in which the CX2 files of the aspects that are copied are UTF-8 with a byte order mark. */
	private static final String BYTE_ORDER_MARK_NETWORK_ID = "0b0b0b0b-0000-4000-8000-00000000000c";

	/** A copy of {@link #NETWORK_ID} with a filterWidgets aspect, which no network in the test resources has. */
	private static final String FILTER_WIDGETS_NETWORK_ID = "0b0b0b0b-0000-4000-8000-000000000009";
	/** The spaces and the line break are there to show that the file is not written again, but copied. */
	private static final String FILTER_WIDGETS = "[ {\"widget\": \"degree\",\n   \"limit\": 1.50} ]";

	// What the failed status of a result says about the failure. It is followed by a reference.
	private static final String PARSE_FAILURE = "The query failed because an aspect file of the network could not be parsed.";
	private static final String READ_FAILURE = "The query failed because the aspect files of the network could not be read.";

	// Node ids of the network. D (161) is the only node that is not a neighbor of B.
	private static final long A = 165, B = 157, C = 163, E = 155, F = 159;

	// Edge ids of the network. C - D (177) is the only edge that is not in the neighborhood of B.
	private static final long A_F = 181, C_A = 179, C_F = 175, C_B = 173, B_A = 171, B_F = 169, B_E = 167;

	private static final String NEIGHBORHOOD_QUERY = "/network/" + NETWORK_ID + "/query";
	private static final String INTERCONNECT_QUERY = "/network/" + NETWORK_ID + "/interconnectquery";

	private static final String EDGE_LIMIT_EXCEEDED = "EdgeLimitExceeded";

	/**
	 * The empty network in CX2. It is written out here, and not taken from the service, so that
	 * a change of what the service answers is a change of this text too. The one in CX1 is
	 * {@link CxConstants#EMPTY_NETWORK} of ndex-object-model.
	 */
	private static final String EMPTY_CX2_NETWORK = "[{\"CXVersion\":\"2.0\",\"hasFragments\":false},{\"metaData\":[]},{\"status\":[{\"success\":true}]}]";

	/** An id that no node of the networks has. */
	private static final long NOT_A_NODE = 999999L;

	/** What the fake Solr index finds for a search string. Any other search string finds nothing. */
	private static final Map<String, List<String>> SOLR_INDEX = Map.of(
			"B", List.of(String.valueOf(B)),
			"A B", List.of(String.valueOf(A), String.valueOf(B)));

	/** A search string that the fake Solr index rejects the way Solr rejects a query it can't parse. */
	private static final String UNPARSABLE_SEARCH_STRING = "name:[";
	private static final String SOLR_PARSE_ERROR = "org.apache.solr.search.SyntaxError: Cannot parse 'name:['";

	/** A search string for which the fake Solr index fails the way the client does when Solr can't be reached. */
	private static final String SOLR_DOWN_SEARCH_STRING = "solr is down";
	private static final String SOLR_DOWN_ERROR = "Server refused connection at: " + SingleNetworkSolrIdxManager.DEFAULT_SOLR_URL;

	/** The Solr clients handed to the service since the start of the test, as network id and client. */
	private static final List<Map.Entry<String, HttpSolrClientBase>> solrClients = new CopyOnWriteArrayList<>();

	/** The queries the fake Solr index received since the start of the test. */
	private static final List<String> solrQueries = new CopyOnWriteArrayList<>();

	private static final ObjectMapper MAPPER = new ObjectMapper();
	/** Reads a document that must be nothing but one JSON value. */
	private static final ObjectReader STRICT_READER = MAPPER.reader().with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
	private static final HttpClient HTTP = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();

	@TempDir
	static Path dataDir;

	private static Server server;
	private static String baseUri;
	private static Level originalLogLevel;

	/**
	 * The service as it is deployed, except that it gets to Solr through {@link #openFakeSolrIndex(String)}.
	 * RESTEasy creates it from its class name.
	 */
	public static class TestApplication extends NeighborhoodQueryApplication {
		public TestApplication() {
			super(new MessageResource(MessageResourceTests::openFakeSolrIndex));
		}
	}

	@BeforeAll
	static void startServer() throws Exception {
		// Without a logback configuration everything is logged at DEBUG, which for Jetty is megabytes
		// per run. The service sets the same level when it starts.
		ch.qos.logback.classic.Logger rootLog = (ch.qos.logback.classic.Logger) LoggerFactory.getLogger(Logger.ROOT_LOGGER_NAME);
		originalLogLevel = rootLog.getLevel();
		rootLog.setLevel(Level.INFO);

		copyAspects(NETWORK_ID, NETWORK_ID);
		copyAspects(NETWORK_ID, TRUNCATED_NODES_NETWORK_ID);
		copyAspects(NETWORK_ID, UNPARSABLE_NODES_NETWORK_ID);
		copyAspects(NO_NODE_DECLARATIONS_NETWORK_ID, NO_NODE_DECLARATIONS_NETWORK_ID);
		copyAspects(NO_DECLARATIONS_NETWORK_ID, NO_DECLARATIONS_NETWORK_ID);
		for (String aspectDir : List.of("aspects", "aspects_cx2")) {
			Path nodes = dataDir.resolve(TRUNCATED_NODES_NETWORK_ID).resolve(aspectDir).resolve("nodes");
			String content = Files.readString(nodes);
			Files.writeString(nodes, content.substring(0, content.length() / 2));
			Files.writeString(dataDir.resolve(UNPARSABLE_NODES_NETWORK_ID).resolve(aspectDir).resolve("nodes"), "not JSON");
		}
		for (String networkId : List.of(TRUNCATED_VISUAL_EDITOR_PROPERTIES_NETWORK_ID, TRUNCATED_FILTER_WIDGETS_NETWORK_ID,
				FILTER_WIDGETS_NOT_A_LIST_NETWORK_ID, UNREADABLE_FILTER_WIDGETS_NETWORK_ID,
				FILTER_WIDGETS_LINK_TO_NOTHING_NETWORK_ID, FILTER_WIDGETS_NETWORK_ID)) {
			copyAspects(NETWORK_ID, networkId);
		}
		Path visualEditorProperties = cx2Aspect(TRUNCATED_VISUAL_EDITOR_PROPERTIES_NETWORK_ID, "visualEditorProperties");
		String stored = Files.readString(visualEditorProperties);
		Files.writeString(visualEditorProperties, stored.substring(0, stored.length() / 2));
		Files.writeString(cx2Aspect(TRUNCATED_FILTER_WIDGETS_NETWORK_ID, "filterWidgets"), FILTER_WIDGETS.substring(0, FILTER_WIDGETS.length() / 2));
		Files.writeString(cx2Aspect(FILTER_WIDGETS_NOT_A_LIST_NETWORK_ID, "filterWidgets"), "{\"widget\": \"degree\"}");
		Files.writeString(cx2Aspect(UNREADABLE_FILTER_WIDGETS_NETWORK_ID, "filterWidgets"), FILTER_WIDGETS);
		cx2Aspect(UNREADABLE_FILTER_WIDGETS_NETWORK_ID, "filterWidgets").toFile().setReadable(false);
		Files.createSymbolicLink(cx2Aspect(FILTER_WIDGETS_LINK_TO_NOTHING_NETWORK_ID, "filterWidgets"), Paths.get("not-there"));
		Files.writeString(cx2Aspect(FILTER_WIDGETS_NETWORK_ID, "filterWidgets"), FILTER_WIDGETS);
		for (String networkId : List.of(UTF16_FILTER_WIDGETS_NETWORK_ID, UTF16_VISUAL_EDITOR_PROPERTIES_NETWORK_ID, BYTE_ORDER_MARK_NETWORK_ID)) {
			copyAspects(NETWORK_ID, networkId);
		}
		Files.writeString(cx2Aspect(UTF16_FILTER_WIDGETS_NETWORK_ID, "filterWidgets"), FILTER_WIDGETS, StandardCharsets.UTF_16);
		visualEditorProperties = cx2Aspect(UTF16_VISUAL_EDITOR_PROPERTIES_NETWORK_ID, "visualEditorProperties");
		Files.writeString(visualEditorProperties, stored, StandardCharsets.UTF_16);
		Files.writeString(cx2Aspect(BYTE_ORDER_MARK_NETWORK_ID, "filterWidgets"), "\uFEFF" + FILTER_WIDGETS);
		Files.writeString(cx2Aspect(BYTE_ORDER_MARK_NETWORK_ID, "visualEditorProperties"), "\uFEFF" + stored);
		NetworkQueryManager.setDataFilePathPrefix(dataDir.toString() + File.separator);

		server = App.createServer(0, TestApplication.class);
		server.start();
		baseUri = "http://localhost:" + port(server) + "/query/v1";
	}

	@AfterAll
	static void stopServer() throws Exception {
		if (server != null)
			server.stop();
		NetworkQueryManager.setDataFilePathPrefix(NetworkQueryManagerTest.ORIG_PATH_PREFIX);
		((ch.qos.logback.classic.Logger) LoggerFactory.getLogger(Logger.ROOT_LOGGER_NAME)).setLevel(originalLogLevel);
	}

	@BeforeEach
	void forgetSolrRequests() {
		solrClients.clear();
		solrQueries.clear();
	}

	// ---------------------------------------------------------------- status

	@Test
	public void testStatus() throws Exception {
		HttpResponse<String> response = get(baseUri + "/status");

		assertEquals(200, response.statusCode());
		assertJsonContentType(response);
		JsonNode status = MAPPER.readTree(response.body());
		assertEquals("online", status.path("status").asText());
		// The build, which a deployment compares with the jar it installed.
		assertEquals(BuildInfo.VERSION, status.path("version").asText());
		assertEquals(BuildInfo.COMMIT, status.path("commit").asText());
		assertEquals(BuildInfo.BRANCH, status.path("branch").asText());
		assertEquals(BuildInfo.TIME, status.path("buildTime").asText());
		// The process that answers, which a deployment compares with the one it started.
		assertEquals(String.valueOf(ProcessHandle.current().pid()), status.path("pid").asText());
		assertEquals(Set.of("status", "version", "commit", "branch", "buildTime", "pid"),
				Set.copyOf(MAPPER.convertValue(status, Map.class).keySet()));
	}

	/** The other tests replace Solr, so this one checks that the application the service really deploys starts. */
	@Test
	public void testStatusOfServerAsDeployed() throws Exception {
		Server deployed = App.createServer(0);
		deployed.start();
		try {
			HttpResponse<String> response = get("http://localhost:" + port(deployed) + "/query/v1/status");

			assertEquals(200, response.statusCode());
			assertEquals("online", MAPPER.readTree(response.body()).path("status").asText());
		} finally {
			deployed.stop();
		}
	}

	// ---------------------------------------------------------------- neighborhood query

	@Test
	public void testNeighborhoodQueryCX1() throws Exception {
		HttpResponse<String> response = post(NEIGHBORHOOD_QUERY, query("B", 1, List.of(B)));

		assertEquals(200, response.statusCode());
		assertJsonContentType(response);
		JsonNode cx = MAPPER.readTree(response.body());
		assertTrue(cx.get(0).has("numberVerification"), "CX1 starts with the number verification");
		assertEquals(Set.of(A, B, C, E, F), ids(aspect(cx, "nodes"), "@id"));
		assertEquals(Set.of(A_F, C_A, C_F, C_B, B_A, B_F, B_E), ids(aspect(cx, "edges"), "@id"));
		assertEquals(Set.of(B), queryNodesCX1(cx));
		assertEquals(NETWORK_ID, networkAttributeCX1(cx, "prov:wasDerivedFrom"));
		assertEquals("NDEx Neighborhood Query/v1.1 (Depth=1; Query terms=\"B\")", networkAttributeCX1(cx, "prov:wasGeneratedBy"));
		assertSuccess(cx);
		assertTrue(solrClients.isEmpty(), "Solr is not asked when the request has node ids");
	}

	@Test
	public void testNeighborhoodQueryCX2() throws Exception {
		HttpResponse<String> response = post(NEIGHBORHOOD_QUERY + "?outputCX2=true", query("B", 1, List.of(B)));

		assertEquals(200, response.statusCode());
		assertJsonContentType(response);
		JsonNode cx = MAPPER.readTree(response.body());
		assertEquals("2.0", cx.get(0).path("CXVersion").asText());
		assertEquals(Set.of(A, B, C, E, F), ids(aspect(cx, "nodes"), "id"));
		assertEquals(Set.of(A_F, C_A, C_F, C_B, B_A, B_F, B_E), ids(aspect(cx, "edges"), "id"));
		assertEquals(Set.of(B), queryNodesCX2(cx));
		assertNoCoordinates(cx);
		JsonNode networkAttributes = aspect(cx, "networkAttributes").get(0);
		assertEquals(NETWORK_ID, networkAttributes.path("prov:wasDerivedFrom").asText());
		assertEquals("NDEx Neighborhood Query/v1.1 (Depth=1; Query terms=\"B\")", networkAttributes.path("prov:wasGeneratedBy").asText());
		assertSuccess(cx);
	}

	// ---------------------------------------------------------------- interconnect query

	@Test
	public void testInterconnectQueryCX1() throws Exception {
		HttpResponse<String> response = post(INTERCONNECT_QUERY, query("A B", 2, List.of(A, B)));

		assertEquals(200, response.statusCode());
		assertJsonContentType(response);
		JsonNode cx = MAPPER.readTree(response.body());
		assertTrue(cx.get(0).has("numberVerification"), "CX1 starts with the number verification");
		// E is left out because it is connected to only one of the query nodes.
		assertEquals(Set.of(A, B, C, F), ids(aspect(cx, "nodes"), "@id"));
		assertEquals(Set.of(A_F, C_A, C_F, C_B, B_A, B_F), ids(aspect(cx, "edges"), "@id"));
		assertEquals(Set.of(A, B), queryNodesCX1(cx));
		assertEquals(NETWORK_ID, networkAttributeCX1(cx, "prov:wasDerivedFrom"));
		assertSuccess(cx);
		assertTrue(solrClients.isEmpty(), "Solr is not asked when the request has node ids");
	}

	@Test
	public void testInterconnectQueryCX2() throws Exception {
		HttpResponse<String> response = post(INTERCONNECT_QUERY + "?outputCX2=true", query("A B", 2, List.of(A, B)));

		assertEquals(200, response.statusCode());
		assertJsonContentType(response);
		JsonNode cx = MAPPER.readTree(response.body());
		assertEquals("2.0", cx.get(0).path("CXVersion").asText());
		assertEquals(Set.of(A, B, C, F), ids(aspect(cx, "nodes"), "id"));
		assertEquals(Set.of(A_F, C_A, C_F, C_B, B_A, B_F), ids(aspect(cx, "edges"), "id"));
		assertEquals(Set.of(A, B), queryNodesCX2(cx));
		assertNoCoordinates(cx);
		assertEquals(NETWORK_ID, aspect(cx, "networkAttributes").get(0).path("prov:wasDerivedFrom").asText());
		assertSuccess(cx);
	}

	/** With a depth of 1 the interconnect query only returns the edges between the query nodes. */
	@Test
	public void testInterconnectQueryCX2DirectOnly() throws Exception {
		HttpResponse<String> response = post(INTERCONNECT_QUERY + "?outputCX2=true", query("A B", 1, List.of(A, B)));

		assertEquals(200, response.statusCode());
		JsonNode cx = MAPPER.readTree(response.body());
		assertEquals(Set.of(A, B), ids(aspect(cx, "nodes"), "id"));
		assertEquals(Set.of(B_A), ids(aspect(cx, "edges"), "id"));
		assertSuccess(cx);
	}

	// ---------------------------------------------------------------- networks without node attributes

	static Stream<String> networksWithoutNodeAttributeDeclarations() {
		return Stream.of(NO_NODE_DECLARATIONS_NETWORK_ID, NO_DECLARATIONS_NETWORK_ID);
	}

	/**
	 * A network whose nodes have no attributes declares no node attributes. A CX2 query on it must
	 * return a complete result, not one that stops after the metadata (#31).
	 */
	@ParameterizedTest(name = "network {0}")
	@MethodSource("networksWithoutNodeAttributeDeclarations")
	public void testCX2QueriesOnNetworkWithoutNodeAttributeDeclarations(String networkId) throws Exception {
		String neighborhood = "/network/" + networkId + "/query?outputCX2=true";
		String interconnect = "/network/" + networkId + "/interconnectquery?outputCX2=true";

		JsonNode cx = completeResult(post(neighborhood, query("B", 1, List.of(B))));
		assertEquals(Set.of(A, B, C, E, F), ids(aspect(cx, "nodes"), "id"));
		assertEquals(Set.of(A_F, C_A, C_F, C_B, B_A, B_F, B_E), ids(aspect(cx, "edges"), "id"));
		assertEquals(Set.of(B), queryNodesCX2(cx));

		// With a depth of 1 the interconnect query is the direct query.
		cx = completeResult(post(interconnect, query("A B", 1, List.of(A, B))));
		assertEquals(Set.of(A, B), ids(aspect(cx, "nodes"), "id"));
		assertEquals(Set.of(B_A), ids(aspect(cx, "edges"), "id"));
		assertEquals(Set.of(A, B), queryNodesCX2(cx));

		cx = completeResult(post(interconnect, query("A B", 2, List.of(A, B))));
		assertEquals(Set.of(A, B, C, F), ids(aspect(cx, "nodes"), "id"));
		assertEquals(Set.of(A_F, C_A, C_F, C_B, B_A, B_F), ids(aspect(cx, "edges"), "id"));
		assertEquals(Set.of(A, B), queryNodesCX2(cx));
	}

	/** Parses a response that must be a 200 with a document that ends with a successful status. */
	private static JsonNode completeResult(HttpResponse<String> response) throws JsonProcessingException {
		assertEquals(200, response.statusCode(), () -> response.uri().toString());
		assertJsonContentType(response);
		JsonNode cx = MAPPER.readTree(response.body());
		assertSuccess(cx);
		return cx;
	}

	// ---------------------------------------------------------------- node coordinates in CX2

	/**
	 * Both query endpoints must keep node coordinates in CX2 output when
	 * preserveCoordinates=true.
	 */
	@ParameterizedTest(name = "{0}?preserveCoordinates=true keeps coordinates")
	@CsvSource({ "query", "interconnectquery" })
	public void testCoordinatesKeptWhenRequested(String endpoint) throws Exception {
		CxNode node = queryCX2(endpoint, "&preserveCoordinates=true").getNodes().get(B);

		assertNotNull(node.getX(), "x coordinate");
		assertNotNull(node.getY(), "y coordinate");
		assertEquals(-70.0, node.getX(), 0.01);
		assertEquals(42.0, node.getY(), 0.01);
	}

	@ParameterizedTest(name = "{0} removes coordinates by default")
	@CsvSource({ "query", "interconnectquery" })
	public void testCoordinatesRemovedByDefault(String endpoint) throws Exception {
		CxNode node = queryCX2(endpoint, "").getNodes().get(B);

		assertNull(node.getX(), "x coordinate");
		assertNull(node.getY(), "y coordinate");
	}

	@ParameterizedTest(name = "{0}?preserveCoordinates=false removes coordinates")
	@CsvSource({ "query", "interconnectquery" })
	public void testCoordinatesRemovedWhenParameterIsFalse(String endpoint) throws Exception {
		CxNode node = queryCX2(endpoint, "&preserveCoordinates=false").getNodes().get(B);

		assertNull(node.getX(), "x coordinate");
		assertNull(node.getY(), "y coordinate");
	}

	/** Posts a CX2 query that starts at node B and returns the parsed result. */
	private static Cx2Network queryCX2(String endpoint, String extraQueryString) throws Exception {
		HttpResponse<String> response = post("/network/" + NETWORK_ID + "/" + endpoint + "?outputCX2=true" + extraQueryString,
				"{\"nodeIds\":[" + B + "],\"searchDepth\":1}");

		assertEquals(200, response.statusCode());
		return new Cx2Network(new ByteArrayInputStream(response.body().getBytes(StandardCharsets.UTF_8)));
	}

	// ---------------------------------------------------------------- empty node set

	/** A query without query nodes is answered with the empty network of the format that was asked for. */
	@Test
	public void testEmptyNodeIdsReturnsEmptyNetwork() throws Exception {
		for (String endpoint : List.of(NEIGHBORHOOD_QUERY, INTERCONNECT_QUERY)) {
			assertEmptyCX1Network(post(endpoint, query("B", 1, List.of())));
			assertEmptyCX2Network(post(endpoint + "?outputCX2=true", query("B", 1, List.of())));
			// What is asked of a result that is not there makes no difference.
			assertEmptyCX2Network(post(endpoint + "?outputCX2=true&preserveCoordinates=true", query("B", 2, List.of(), 1, true)));
		}
		assertTrue(solrClients.isEmpty(), "Solr is not asked when the request has node ids");
	}

	/**
	 * The service has the empty CX2 network as a text, because ndex-object-model has one for CX1
	 * only. It has to stay the document that the CX2 writer of ndex-object-model writes for a
	 * network without aspects, and one that its CX2 readers read.
	 */
	@Test
	public void testEmptyCX2NetworkIsTheOneOfTheObjectModel() throws Exception {
		ByteArrayOutputStream written = new ByteArrayOutputStream();
		CXWriter writer = new CXWriter(written, false);
		writer.writeMetadata(List.of());
		writer.finish();

		assertEquals(EMPTY_CX2_NETWORK, MessageResource.EMPTY_CX2_NETWORK);
		assertEquals(STRICT_READER.readTree(written.toByteArray()), STRICT_READER.readTree(MessageResource.EMPTY_CX2_NETWORK));
		assertReadAsEmptyCX2Network(MessageResource.EMPTY_CX2_NETWORK);
	}

	/**
	 * Node ids that are not in the network are not an error. The result is a complete document
	 * without nodes or edges, and nothing in it stands for the ids: no node is flagged as a query
	 * node, and the metadata counts no node.
	 */
	@ParameterizedTest(name = "{0} with depth {1}")
	@CsvSource({ "query,1", "interconnectquery,1", "interconnectquery,2" })
	public void testNodeIdsNotInNetwork(String endpoint, int depth) throws Exception {
		String path = "/network/" + NETWORK_ID + "/" + endpoint;
		HttpResponse<String> cx1Response = post(path, query("X", depth, List.of(NOT_A_NODE)));
		HttpResponse<String> cx2Response = post(path + "?outputCX2=true", query("X", depth, List.of(NOT_A_NODE)));

		assertEquals(200, cx1Response.statusCode());
		JsonNode cx1 = STRICT_READER.readTree(cx1Response.body());
		assertEquals(Set.of(), ids(aspect(cx1, "nodes"), "@id"));
		assertEquals(Set.of(), ids(aspect(cx1, "edges"), "@id"));
		assertEquals(List.of(), aspect(cx1, "nodeAttributes"), "attributes of nodes that are not in the result");
		assertEquals(0, nodeCountInMetaDataCX1(cx1), "nodes counted in the metadata");
		assertSuccess(cx1);

		assertEquals(200, cx2Response.statusCode());
		JsonNode cx2 = STRICT_READER.readTree(cx2Response.body());
		assertEquals(Set.of(), ids(aspect(cx2, "nodes"), "id"));
		assertEquals(Set.of(), ids(aspect(cx2, "edges"), "id"));
		assertSuccess(cx2);
	}

	/**
	 * A node id that is not in the network is left out. The query nodes that are in the network
	 * are answered as if it had not been asked for: B and its 4 neighbors, of which B is the query node.
	 */
	@Test
	public void testNodeIdNotInNetworkIsLeftOutOfTheResult() throws Exception {
		HttpResponse<String> cx1Response = post(NEIGHBORHOOD_QUERY, query("B X", 1, List.of(B, NOT_A_NODE)));
		HttpResponse<String> cx2Response = post(NEIGHBORHOOD_QUERY + "?outputCX2=true", query("B X", 1, List.of(B, NOT_A_NODE)));

		assertEquals(200, cx1Response.statusCode());
		JsonNode cx1 = STRICT_READER.readTree(cx1Response.body());
		assertEquals(Set.of(A, B, C, E, F), ids(aspect(cx1, "nodes"), "@id"));
		assertEquals(Set.of(B), queryNodesCX1(cx1));
		assertEquals(Set.of(B), ids(aspect(cx1, "nodeAttributes"), "po"), "nodes with attributes");
		assertEquals(5, nodeCountInMetaDataCX1(cx1), "nodes counted in the metadata");
		assertSuccess(cx1);

		assertEquals(200, cx2Response.statusCode());
		JsonNode cx2 = STRICT_READER.readTree(cx2Response.body());
		assertEquals(Set.of(A, B, C, E, F), ids(aspect(cx2, "nodes"), "id"));
		assertEquals(Set.of(B), queryNodesCX2(cx2));
		assertSuccess(cx2);
	}

	// ---------------------------------------------------------------- search string, resolved by Solr

	@Test
	public void testNeighborhoodQueryBySearchString() throws Exception {
		HttpResponse<String> response = post(NEIGHBORHOOD_QUERY + "?outputCX2=true", query("B", 1, null));

		assertEquals(200, response.statusCode());
		JsonNode cx = MAPPER.readTree(response.body());
		assertEquals(Set.of(A, B, C, E, F), ids(aspect(cx, "nodes"), "id"));
		assertEquals(Set.of(B), queryNodesCX2(cx));
		assertSuccess(cx);
		assertSolrWasAskedOnce(NETWORK_ID, "B");
	}

	@Test
	public void testInterconnectQueryBySearchString() throws Exception {
		HttpResponse<String> response = post(INTERCONNECT_QUERY, query("A B", 2, null));

		assertEquals(200, response.statusCode());
		JsonNode cx = MAPPER.readTree(response.body());
		assertEquals(Set.of(A, B, C, F), ids(aspect(cx, "nodes"), "@id"));
		assertEquals(Set.of(A, B), queryNodesCX1(cx));
		assertSuccess(cx);
		assertSolrWasAskedOnce(NETWORK_ID, "A B");
	}

	/** A search that finds no node is answered with the empty network of the format that was asked for. */
	@Test
	public void testSearchStringWithoutMatchReturnsEmptyNetwork() throws Exception {
		for (String endpoint : List.of(NEIGHBORHOOD_QUERY, INTERCONNECT_QUERY)) {
			forgetSolrRequests();
			assertEmptyCX1Network(post(endpoint, query("no such node", 1, null)));
			assertSolrWasAskedOnce(NETWORK_ID, "no such node");

			forgetSolrRequests();
			assertEmptyCX2Network(post(endpoint + "?outputCX2=true", query("no such node", 1, null)));
			assertSolrWasAskedOnce(NETWORK_ID, "no such node");
		}
	}

	/** A search string that Solr can't parse is the client's mistake, and is reported as such. */
	@Test
	public void testSearchStringRejectedBySolrIsBadRequest() throws Exception {
		for (String endpoint : List.of(NEIGHBORHOOD_QUERY, INTERCONNECT_QUERY)) {
			forgetSolrRequests();

			HttpResponse<String> response = post(endpoint, query(UNPARSABLE_SEARCH_STRING, 1, null));

			assertEquals(400, response.statusCode(), endpoint);
			assertJsonContentType(response);
			JsonNode error = MAPPER.readTree(response.body());
			assertEquals("NDEx_Bad_Request_Exception", error.path("errorCode").asText(), endpoint);
			assertEquals(SOLR_PARSE_ERROR, error.path("message").asText(), endpoint);
			assertSolrWasAskedOnce(NETWORK_ID, UNPARSABLE_SEARCH_STRING);
		}
	}

	@Test
	public void testSolrFailureIsServerError() throws Exception {
		for (String endpoint : List.of(NEIGHBORHOOD_QUERY, INTERCONNECT_QUERY)) {
			forgetSolrRequests();

			HttpResponse<String> response = post(endpoint, query(SOLR_DOWN_SEARCH_STRING, 1, null));

			assertErrorObject(response, 500, "Uncaught exception " + SolrServerException.class.getName() + ": " + SOLR_DOWN_ERROR);
			assertSolrWasAskedOnce(NETWORK_ID, SOLR_DOWN_SEARCH_STRING);
		}
	}

	// ---------------------------------------------------------------- invalid requests

	@Test
	public void testInvalidNetworkId() throws Exception {
		for (String endpoint : List.of("/network/not-a-uuid/query", "/network/not-a-uuid/interconnectquery")) {
			HttpResponse<String> response = post(endpoint, query("B", 1, List.of(B)));

			assertErrorObject(response, 400, "NDEx_Bad_Request_Exception", "Invalid network id: not-a-uuid");
		}
	}

	@Test
	public void testMissingBody() throws Exception {
		for (String endpoint : List.of(NEIGHBORHOOD_QUERY, INTERCONNECT_QUERY)) {
			HttpResponse<String> response = post(endpoint, "");

			assertErrorObject(response, 400, "NDEx_Bad_Request_Exception", "The request has no body.");
		}
	}

	@Test
	public void testBodyWithoutStartingNodes() throws Exception {
		for (String endpoint : List.of(NEIGHBORHOOD_QUERY, INTERCONNECT_QUERY)) {
			HttpResponse<String> response = post(endpoint, "{\"searchDepth\":1}");

			assertErrorObject(response, 400, "NDEx_Bad_Request_Exception", "The request has neither nodeIds nor a searchString.");
		}
		assertTrue(solrClients.isEmpty(), "Solr is not asked when there is nothing to search for");
	}

	/** Errors that RESTEasy raises before a resource method is called get the same error object. */
	@Test
	public void testWrongHttpMethod() throws Exception {
		HttpResponse<String> response = get(baseUri + NEIGHBORHOOD_QUERY);

		assertEquals(405, response.statusCode());
		assertTrue(response.headers().firstValue("Allow").orElse("").contains("POST"), "the methods that are allowed");
		assertJsonContentType(response);
		JsonNode error = MAPPER.readTree(response.body());
		assertEquals("NDEx_Exception", error.path("errorCode").asText());
		assertFalse(error.has("stackTrace"), "the stack trace is only in the log");
	}

	@Test
	public void testUnknownPath() throws Exception {
		HttpResponse<String> response = get(baseUri + "/nosuchthing");

		assertEquals(404, response.statusCode());
		assertJsonContentType(response);
	}

	@Test
	public void testMalformedBody() throws Exception {
		for (String endpoint : List.of(NEIGHBORHOOD_QUERY, INTERCONNECT_QUERY)) {
			HttpResponse<String> response = post(endpoint, "{\"searchString\":\"B\",\"nodeIds\":[");

			assertEquals(400, response.statusCode(), endpoint);
		}
	}

	// ---------------------------------------------------------------- edge limit

	@Test
	public void testNeighborhoodQueryOverEdgeLimitIsError() throws Exception {
		String query = query("B", 1, List.of(B), 3, true);

		assertEdgeLimitError(post(NEIGHBORHOOD_QUERY, query), "@id");
		assertEdgeLimitError(post(NEIGHBORHOOD_QUERY + "?outputCX2=true", query), "id");
	}

	@Test
	public void testNeighborhoodQueryOverEdgeLimitIsTruncatedCX1() throws Exception {
		HttpResponse<String> response = post(NEIGHBORHOOD_QUERY, query("B", 1, List.of(B), 3, false));

		assertEquals(200, response.statusCode());
		JsonNode cx = MAPPER.readTree(response.body());
		assertEquals(3, aspect(cx, "edges").size());
		assertEquals("true", networkAttributeCX1(cx, EDGE_LIMIT_EXCEEDED));
		assertEquals(Set.of(B), queryNodesCX1(cx));
		assertSuccess(cx);
	}

	@Test
	public void testNeighborhoodQueryOverEdgeLimitIsTruncatedCX2() throws Exception {
		HttpResponse<String> response = post(NEIGHBORHOOD_QUERY + "?outputCX2=true", query("B", 1, List.of(B), 3, false));

		assertEquals(200, response.statusCode());
		JsonNode cx = MAPPER.readTree(response.body());
		assertEquals(3, aspect(cx, "edges").size());
		assertTrue(aspect(cx, "networkAttributes").get(0).path(EDGE_LIMIT_EXCEEDED).asBoolean());
		assertEquals(Set.of(B), queryNodesCX2(cx));
		assertSuccess(cx);
	}

	@Test
	public void testNeighborhoodQueryWithinEdgeLimit() throws Exception {
		// The neighborhood of B has exactly 7 edges.
		HttpResponse<String> response = post(NEIGHBORHOOD_QUERY + "?outputCX2=true", query("B", 1, List.of(B), 7, true));

		assertEquals(200, response.statusCode());
		JsonNode cx = MAPPER.readTree(response.body());
		assertEquals(7, aspect(cx, "edges").size());
		assertFalse(aspect(cx, "networkAttributes").get(0).has(EDGE_LIMIT_EXCEEDED));
		assertSuccess(cx);
	}

	@Test
	public void testInterconnectQueryOverEdgeLimitIsError() throws Exception {
		String query = query("A B", 2, List.of(A, B), 1, true);

		assertEdgeLimitError(post(INTERCONNECT_QUERY, query), "@id");
		assertEdgeLimitError(post(INTERCONNECT_QUERY + "?outputCX2=true", query), "id");
	}

	@Test
	public void testInterconnectQueryOverEdgeLimitIsTruncatedCX1() throws Exception {
		HttpResponse<String> response = post(INTERCONNECT_QUERY, query("A B", 2, List.of(A, B), 1, false));

		assertEquals(200, response.statusCode());
		JsonNode cx = MAPPER.readTree(response.body());
		assertEquals(1, aspect(cx, "edges").size());
		assertEquals("true", networkAttributeCX1(cx, EDGE_LIMIT_EXCEEDED));
		assertSuccess(cx);
	}

	@Test
	public void testInterconnectQueryOverEdgeLimitIsTruncatedCX2() throws Exception {
		HttpResponse<String> response = post(INTERCONNECT_QUERY + "?outputCX2=true", query("A B", 2, List.of(A, B), 1, false));

		assertEquals(200, response.statusCode());
		JsonNode cx = MAPPER.readTree(response.body());
		assertEquals(1, aspect(cx, "edges").size());
		assertTrue(aspect(cx, "networkAttributes").get(0).path(EDGE_LIMIT_EXCEEDED).asBoolean());
		assertSuccess(cx);
	}

	// ---------------------------------------------------------------- failures in the writer thread

	/**
	 * The status of the response is sent before the writer thread reads the network, so a failure
	 * while the result is written can't change it. The client still gets a 200, with a result that
	 * is a complete JSON document and ends with a failed status, which is how a client can tell
	 * that the result is not complete. What was written before the failure stays in the result.
	 *
	 * Here the writer fails with an unchecked exception, in the middle of the nodes.
	 */
	@Test
	public void testFailureWhileWritingEndsWithFailedStatus() throws Exception {
		for (HttpResponse<String> response : queryAllEndpoints(TRUNCATED_NODES_NETWORK_ID)) {
			JsonNode cx = assertQueryFailed(response, PARSE_FAILURE);
			assertTrue(hasAspect(cx, "nodes"), () -> "Expected the failure to be in the nodes: " + response.body());
		}
	}

	/** As above, but the writer fails with an IOException, when it opens the nodes. */
	@Test
	public void testFailureOnUnparsableAspectFileEndsWithFailedStatus() throws Exception {
		for (HttpResponse<String> response : queryAllEndpoints(UNPARSABLE_NODES_NETWORK_ID)) {
			assertQueryFailed(response, PARSE_FAILURE);
		}
	}

	/**
	 * The failed status has a reference and nothing of the exception. The exception is in the log, 
	 * with the same reference, so that a failure a client reports can be found there.
	 */
	@Test
	public void testFailureIsLoggedWithTheReferenceOfTheFailedStatus() throws Exception {
		ch.qos.logback.classic.Logger log = (ch.qos.logback.classic.Logger) MessageResource.logger;
		ListAppender<ILoggingEvent> appender = new ListAppender<>();
		appender.start();
		log.addAppender(appender);
		try {
			HttpResponse<String> response = post("/network/" + UNPARSABLE_NODES_NETWORK_ID + "/query", query("B", 1, List.of(B)));

			String error = status(assertQueryFailed(response, PARSE_FAILURE)).path("error").asText();
			String reference = error.substring(error.length() - 8);
			List<ILoggingEvent> errors = new ArrayList<>();
			synchronized (appender) {
				for (ILoggingEvent event : appender.list) {
					if (event.getLevel() == Level.ERROR)
						errors.add(event);
				}
			}
			assertEquals(1, errors.size(), () -> "Logged errors: " + errors);
			assertEquals("Neighborhood query on network " + UNPARSABLE_NODES_NETWORK_ID + " failed. Reference: " + reference,
					errors.get(0).getFormattedMessage());
			assertNotNull(errors.get(0).getThrowableProxy(), "The exception is logged");
			assertTrue(errors.get(0).getThrowableProxy().getMessage().startsWith("Unrecognized token 'not'"),
					() -> errors.get(0).getThrowableProxy().getMessage());
		} finally {
			log.detachAppender(appender);
		}
	}

	// ---------------------------------------------------------------- aspects that are copied as they are stored

	/**
	 * A CX2 result takes over the visualEditorProperties and the filterWidgets of the network as they are stored:
	 * the file goes into the result without being written again.
	 */
	@Test
	public void testAspectIsCopiedAsItIsStored() throws Exception {
		List<HttpResponse<String>> responses = queryAllEndpoints(FILTER_WIDGETS_NETWORK_ID);

		for (HttpResponse<String> response : List.of(responses.get(1), responses.get(3))) {
			JsonNode cx = completeResult(response);
			assertTrue(response.body().contains("{\"filterWidgets\":" + FILTER_WIDGETS + "}"), response::body);
			assertEquals(MAPPER.readTree(FILTER_WIDGETS).get(0), aspect(cx, "filterWidgets").get(0));
			assertEquals(1, aspect(cx, "visualEditorProperties").size());
		}
	}

	/**
	 * A byte order mark at the start of the file of a copied aspect is fine for a JSON parser, but it would end up
	 * in the middle of the result, where it is not JSON. The aspect is copied without it.
	 */
	@Test
	public void testByteOrderMarkOfCopiedAspectIsLeftOut() throws Exception {
		List<HttpResponse<String>> responses = queryAllEndpoints(BYTE_ORDER_MARK_NETWORK_ID);

		for (HttpResponse<String> response : List.of(responses.get(1), responses.get(3))) {
			assertEquals(200, response.statusCode());
			assertFalse(response.body().contains("\uFEFF"), response::body);
			JsonNode cx = STRICT_READER.readTree(response.body());
			assertSuccess(cx);
			assertEquals(MAPPER.readTree(FILTER_WIDGETS).get(0), aspect(cx, "filterWidgets").get(0));
			assertEquals(aspect(completeResult(queryAllEndpoints(NETWORK_ID).get(1)), "visualEditorProperties"), aspect(cx, "visualEditorProperties"));
		}
	}

	static Stream<Arguments> networksWithDamagedCopiedAspect() {
		return Stream.of(
				Arguments.of(TRUNCATED_VISUAL_EDITOR_PROPERTIES_NETWORK_ID, "visualEditorProperties", PARSE_FAILURE),
				Arguments.of(TRUNCATED_FILTER_WIDGETS_NETWORK_ID, "filterWidgets", PARSE_FAILURE),
				Arguments.of(FILTER_WIDGETS_NOT_A_LIST_NETWORK_ID, "filterWidgets", PARSE_FAILURE),
				Arguments.of(UTF16_FILTER_WIDGETS_NETWORK_ID, "filterWidgets", PARSE_FAILURE),
				Arguments.of(UTF16_VISUAL_EDITOR_PROPERTIES_NETWORK_ID, "visualEditorProperties", PARSE_FAILURE),
				Arguments.of(UNREADABLE_FILTER_WIDGETS_NETWORK_ID, "filterWidgets", READ_FAILURE),
				Arguments.of(FILTER_WIDGETS_LINK_TO_NOTHING_NETWORK_ID, "filterWidgets", READ_FAILURE));
	}

	/**
	 * Because such a file is not parsed on its way into the result, a damaged one used to make the whole result
	 * invalid JSON: with a successful status when the file was cut short, and with a failed status in the middle of
	 * the aspect when the file could not be read. Now the file is checked before anything of the aspect is written,
	 * and a damaged one fails the query like any other aspect file does.
	 */
	@ParameterizedTest
	@MethodSource("networksWithDamagedCopiedAspect")
	public void testDamagedCopiedAspectEndsWithFailedStatus(String networkId, String aspectName, String failure) throws Exception {
		if (networkId.equals(UNREADABLE_FILTER_WIDGETS_NETWORK_ID))
			assumeFalse(Files.isReadable(cx2Aspect(networkId, aspectName)), "This user can read a file without the permission, as root can.");

		List<HttpResponse<String>> responses = queryAllEndpoints(networkId);

		// A CX1 result is made from the CX1 files, which are fine.
		completeResult(responses.get(0));
		completeResult(responses.get(2));
		for (HttpResponse<String> response : List.of(responses.get(1), responses.get(3))) {
			JsonNode cx = assertQueryFailed(response, failure);
			assertFalse(hasAspect(cx, aspectName), () -> "Nothing of the damaged aspect should be in the result: " + response.body());
			assertFalse(aspect(cx, "nodes").isEmpty(), () -> "Expected the nodes to have been written before the failure: " + response.body());
		}
	}

	// ---------------------------------------------------------------- networks that are not on disk

	/** Whether the network is there is checked before the response is started, so it can be a 404. */
	@Test
	public void testUnknownNetworkIsNotFound() throws Exception {
		List<HttpResponse<String>> responses = queryAllEndpoints(UNKNOWN_NETWORK_ID);

		assertNotFound(responses.get(0), UNKNOWN_NETWORK_ID, "CX1");
		assertNotFound(responses.get(1), UNKNOWN_NETWORK_ID, "CX2");
		assertNotFound(responses.get(2), UNKNOWN_NETWORK_ID, "CX1");
		assertNotFound(responses.get(3), UNKNOWN_NETWORK_ID, "CX2");
	}

	/** The network is checked first: Solr is not asked about it, and an empty list of nodes is not an empty result. */
	@Test
	public void testUnknownNetworkIsNotFoundBeforeTheStartingNodesAreLookedUp() throws Exception {
		for (String endpoint : List.of("/network/" + UNKNOWN_NETWORK_ID + "/query", "/network/" + UNKNOWN_NETWORK_ID + "/interconnectquery")) {
			assertNotFound(post(endpoint, query("B", 1, null)), UNKNOWN_NETWORK_ID, "CX1");
			assertNotFound(post(endpoint, query("B", 1, List.of())), UNKNOWN_NETWORK_ID, "CX1");
			assertEquals(List.of(), new ArrayList<>(solrClients), "Solr indexes opened");
		}
	}

	/** A query reads the aspects of the format it returns, so a network that is only stored in CX2 has no CX1 result. */
	@Test
	public void testNetworkWithoutAspectsOfTheRequestedFormatIsNotFound() throws Exception {
		List<HttpResponse<String>> responses = queryAllEndpoints(NO_DECLARATIONS_NETWORK_ID);

		assertNotFound(responses.get(0), NO_DECLARATIONS_NETWORK_ID, "CX1");
		assertSuccess(completeResult(responses.get(1)));
		assertNotFound(responses.get(2), NO_DECLARATIONS_NETWORK_ID, "CX1");
		assertSuccess(completeResult(responses.get(3)));
	}

	/** After the failures above the server still answers, and a query on an intact network is complete. */
	@Test
	public void testServerWorksAfterWriterFailure() throws Exception {
		queryAllEndpoints(TRUNCATED_NODES_NETWORK_ID);
		queryAllEndpoints(UNPARSABLE_NODES_NETWORK_ID);
		queryAllEndpoints(UNKNOWN_NETWORK_ID);

		HttpResponse<String> response = post(NEIGHBORHOOD_QUERY, query("B", 1, List.of(B)));

		assertEquals(200, response.statusCode());
		JsonNode cx = MAPPER.readTree(response.body());
		assertEquals(Set.of(A, B, C, E, F), ids(aspect(cx, "nodes"), "@id"));
		assertSuccess(cx);
	}

	// ---------------------------------------------------------------- fake Solr

	/**
	 * Stands in for the Solr index of a network. The manager is the real one, only the
	 * client that would send the query to Solr is replaced.
	 */
	private static SingleNetworkSolrIdxManager openFakeSolrIndex(String networkId) {
		HttpSolrClientBase client = mock(HttpSolrClientBase.class);
		try {
			expect(client.getDefaultCollection()).andReturn(networkId);
			expect(client.query(anyObject(SolrParams.class), eq(SolrRequest.METHOD.POST)))
					.andAnswer(() -> searchFakeSolrIndex(networkId, (SolrParams) getCurrentArguments()[0]));
			client.close();
			expectLastCall();
		} catch (SolrServerException | IOException e) {
			throw new AssertionError(e);
		}
		replay(client);
		solrClients.add(Map.entry(networkId, client));
		return new SingleNetworkSolrIdxManager(client);
	}

	private static QueryResponse searchFakeSolrIndex(String networkId, SolrParams params) throws SolrServerException {
		String query = params.get(CommonParams.Q);
		solrQueries.add(query);
		if (SOLR_DOWN_SEARCH_STRING.equals(query)) {
			throw new SolrServerException(SOLR_DOWN_ERROR);
		}
		if (UNPARSABLE_SEARCH_STRING.equals(query)) {
			throw new RemoteSolrException(SingleNetworkSolrIdxManager.DEFAULT_SOLR_URL + "/" + networkId, 400, SOLR_PARSE_ERROR, null);
		}
		SolrDocumentList documents = new SolrDocumentList();
		for (String nodeId : SOLR_INDEX.getOrDefault(query, List.of())) {
			SolrDocument document = new SolrDocument();
			document.setField(SingleNetworkSolrIdxManager.ID, nodeId);
			documents.add(document);
		}
		NamedList<Object> body = new NamedList<>();
		body.add("response", documents);
		QueryResponse response = new QueryResponse();
		response.setResponse(body);
		return response;
	}

	/** Checks that one index was opened, for the right network, queried once with the search string and closed. */
	private static void assertSolrWasAskedOnce(String networkId, String searchString) {
		assertEquals(1, solrClients.size(), "Solr indexes opened");
		assertEquals(networkId, solrClients.get(0).getKey());
		assertEquals(List.of(searchString), new ArrayList<>(solrQueries));
		verify(solrClients.get(0).getValue());
	}

	// ---------------------------------------------------------------- helpers

	private static void copyAspects(String fromNetworkId, String toNetworkId) throws IOException {
		for (String aspectDir : List.of("aspects", "aspects_cx2")) {
			Path from = Paths.get("src", "test", "resources", fromNetworkId, aspectDir);
			// A network that is only in CX2 has no aspects directory.
			if (!Files.isDirectory(from))
				continue;
			Path to = Files.createDirectories(dataDir.resolve(toNetworkId).resolve(aspectDir));
			try (Stream<Path> aspects = Files.list(from)) {
				for (Path aspect : (Iterable<Path>) aspects::iterator) {
					// Some aspects are links, as they are on an NDEx server. They are copied as links.
					Files.copy(aspect, to.resolve(aspect.getFileName()), LinkOption.NOFOLLOW_LINKS);
				}
			}
		}
	}

	private static int port(Server jetty) {
		return ((ServerConnector) jetty.getConnectors()[0]).getLocalPort();
	}

	private static HttpResponse<String> get(String uri) throws IOException, InterruptedException {
		HttpRequest request = HttpRequest.newBuilder(URI.create(uri)).timeout(Duration.ofSeconds(30)).GET().build();
		return HTTP.send(request, HttpResponse.BodyHandlers.ofString());
	}

	private static HttpResponse<String> post(String path, String body) throws IOException, InterruptedException {
		HttpRequest request = HttpRequest.newBuilder(URI.create(baseUri + path)).timeout(Duration.ofSeconds(30))
				.header("Content-Type", "application/json")
				.POST(HttpRequest.BodyPublishers.ofString(body)).build();
		return HTTP.send(request, HttpResponse.BodyHandlers.ofString());
	}

	/** Runs a query that has more than one edge in its result on both endpoints of a network, in CX1 and CX2. */
	private static List<HttpResponse<String>> queryAllEndpoints(String networkId) throws IOException, InterruptedException {
		String neighborhood = "/network/" + networkId + "/query";
		String interconnect = "/network/" + networkId + "/interconnectquery";
		return List.of(
				post(neighborhood, query("B", 1, List.of(B))),
				post(neighborhood + "?outputCX2=true", query("B", 1, List.of(B))),
				post(interconnect, query("A B", 2, List.of(A, B))),
				post(interconnect + "?outputCX2=true", query("A B", 2, List.of(A, B))));
	}

	private static String query(String searchString, int depth, List<Long> nodeIds) throws JsonProcessingException {
		return query(searchString, depth, nodeIds, 0, false);
	}

	/**
	 * The request body, serialized from the same object as the NDEx server sends.
	 * @param nodeIds the query nodes, or null to have the search string resolved by Solr.
	 * @param edgeLimit the most edges the result may have, or 0 for no limit.
	 */
	private static String query(String searchString, int depth, List<Long> nodeIds, int edgeLimit,
			boolean errorWhenLimitIsOver) throws JsonProcessingException {
		SimplePathQuery query = new SimplePathQuery();
		query.setSearchString(searchString);
		query.setSearchDepth(depth);
		query.setNodeIds(nodeIds);
		query.setEdgeLimit(edgeLimit);
		query.setErrorWhenLimitIsOver(errorWhenLimitIsOver);
		return MAPPER.writeValueAsString(query);
	}

	/** The elements of an aspect, from all the fragments of the aspect in a CX1 or CX2 document. */
	private static List<JsonNode> aspect(JsonNode cx, String aspectName) {
		List<JsonNode> elements = new ArrayList<>();
		for (JsonNode fragment : cx) {
			for (JsonNode element : fragment.path(aspectName)) {
				elements.add(element);
			}
		}
		return elements;
	}

	private static Set<Long> ids(List<JsonNode> elements, String idField) {
		Set<Long> ids = new TreeSet<>();
		for (JsonNode element : elements) {
			ids.add(element.get(idField).asLong());
		}
		return ids;
	}

	/** The number of nodes that the metadata of a CX1 document gives, or 0 if it gives none. The last metadata that gives it counts. */
	private static long nodeCountInMetaDataCX1(JsonNode cx) {
		long count = 0;
		for (JsonNode entry : aspect(cx, "metaData")) {
			if (entry.path("name").asText().equals("nodes") && entry.has("elementCount"))
				count = entry.get("elementCount").asLong();
		}
		return count;
	}

	private static void assertEmptyCX1Network(HttpResponse<String> response) throws JsonProcessingException {
		assertEquals(200, response.statusCode(), () -> response.uri().toString());
		assertJsonContentType(response);
		assertEquals(CxConstants.EMPTY_NETWORK, response.body(), () -> response.uri().toString());
		assertSuccess(MAPPER.readTree(response.body()));
	}

	private static void assertEmptyCX2Network(HttpResponse<String> response) throws Exception {
		assertEquals(200, response.statusCode(), () -> response.uri().toString());
		assertJsonContentType(response);
		assertEquals(EMPTY_CX2_NETWORK, response.body(), () -> response.uri().toString());
		assertReadAsEmptyCX2Network(response.body());
	}

	/**
	 * The CX2 readers of ndex-object-model, which is what a client written in Java reads a result
	 * with, have to read the document as a network without nodes and edges. They fail on a CX1 document.
	 */
	private static void assertReadAsEmptyCX2Network(String document) throws Exception {
		Cx2Network network = new Cx2Network(new ByteArrayInputStream(document.getBytes(StandardCharsets.UTF_8)));
		assertEquals(Map.of(), network.getNodes(), "nodes");
		assertEquals(Map.of(), network.getEdges(), "edges");
		assertNull(network.getErrorMessage(), "error");

		CXReader reader = new CXReader(new ByteArrayInputStream(document.getBytes(StandardCharsets.UTF_8)));
		assertFalse(reader.iterator().hasNext(), "The document has an aspect element");
	}

	private static Set<Long> queryNodesCX1(JsonNode cx) {
		Set<Long> nodeIds = new TreeSet<>();
		for (JsonNode attribute : aspect(cx, "nodeAttributes")) {
			if (attribute.path("n").asText().equals("querynode") && attribute.path("v").asText().equals("true"))
				nodeIds.add(attribute.get("po").asLong());
		}
		return nodeIds;
	}

	private static Set<Long> queryNodesCX2(JsonNode cx) {
		Set<Long> nodeIds = new TreeSet<>();
		for (JsonNode node : aspect(cx, "nodes")) {
			if (node.path("v").path("querynode").asBoolean())
				nodeIds.add(node.get("id").asLong());
		}
		return nodeIds;
	}

	private static String networkAttributeCX1(JsonNode cx, String name) {
		for (JsonNode attribute : aspect(cx, "networkAttributes")) {
			if (attribute.path("n").asText().equals(name))
				return attribute.path("v").asText();
		}
		return null;
	}

	/**
	 * The status that ends a CX document. It is wrapped in a status aspect, except when
	 * the CX2 writer reports an error, which it writes as a bare object.
	 */
	private static JsonNode status(JsonNode cx) {
		JsonNode last = cx.get(cx.size() - 1);
		return last.has("status") ? last.get("status").get(0) : last;
	}

	private static void assertSuccess(JsonNode cx) {
		assertTrue(status(cx).path("success").asBoolean(), () -> "Expected a successful status but the result ends with " + cx.get(cx.size() - 1));
	}

	/** The limit is reported in the status of the CX, under a 200, and the result has no nodes. */
	private static void assertEdgeLimitError(HttpResponse<String> response, String idField) throws JsonProcessingException {
		assertEquals(200, response.statusCode());
		assertJsonContentType(response);
		JsonNode cx = MAPPER.readTree(response.body());
		JsonNode status = status(cx);
		assertTrue(status.has("success"), () -> "Expected a status but the result ends with " + status);
		assertFalse(status.path("success").asBoolean());
		assertEquals(EDGE_LIMIT_EXCEEDED, status.path("error").asText());
		assertEquals(Set.of(), ids(aspect(cx, "nodes"), idField));
	}

	/**
	 * Checks the result of a query that failed after the edges were written: it is one JSON document,
	 * it has the edges, and its last element is a failed status. The error of the status is a fixed sentence
	 * and a reference. Nothing else is in it, so nothing of the exception is.
	 * @param failure the sentence that says what failed.
	 * @return the result.
	 */
	private static JsonNode assertQueryFailed(HttpResponse<String> response, String failure) throws JsonProcessingException {
		assertEquals(200, response.statusCode());
		assertJsonContentType(response);
		String body = response.body();
		JsonNode cx = STRICT_READER.readTree(body);
		assertFalse(aspect(cx, "edges").isEmpty(), () -> "Expected the edges to have been written before the failure: " + body);
		JsonNode status = status(cx);
		assertTrue(status.has("success"), () -> "Expected a status but the result ends with " + status);
		assertFalse(status.path("success").asBoolean(), () -> "Expected a failed status but the result ends with " + status);
		String error = status.path("error").asText();
		assertTrue(error.matches(Pattern.quote(failure + " The result is incomplete. Reference: ") + "[0-9a-f]{8}"), error);
		assertEquals(1, body.split("\"success\"", -1).length - 1, () -> "Expected one status: " + body);
		return cx;
	}

	/** The file of an aspect of a network in the data directory of the test, in CX2. */
	private static Path cx2Aspect(String networkId, String aspectName) {
		return dataDir.resolve(networkId).resolve("aspects_cx2").resolve(aspectName);
	}

	private static boolean hasAspect(JsonNode cx, String aspectName) {
		for (JsonNode fragment : cx) {
			if (fragment.has(aspectName))
				return true;
		}
		return false;
	}

	private static void assertNotFound(HttpResponse<String> response, String networkId, String format) throws JsonProcessingException {
		assertErrorObject(response, 404, "NDEx_Object_Not_Found_Exception",
				"Network " + networkId + " was not found, or it has no " + format + " aspects.");
	}

	/** Checks an error response in the NDEx error format, which is what the NDEx server reads the message from. */
	private static void assertErrorObject(HttpResponse<String> response, int status, String message) throws JsonProcessingException {
		assertErrorObject(response, status, "NDEx_Exception", message);
	}

	private static void assertErrorObject(HttpResponse<String> response, int status, String errorCode, String message) throws JsonProcessingException {
		assertEquals(status, response.statusCode(), () -> response.uri().toString());
		assertJsonContentType(response);
		JsonNode error = MAPPER.readTree(response.body());
		assertEquals(errorCode, error.path("errorCode").asText(), () -> response.uri().toString());
		assertEquals(message, error.path("message").asText(), () -> response.uri().toString());
		assertFalse(error.has("stackTrace"), "the stack trace is only in the log");
	}

	private static void assertJsonContentType(HttpResponse<String> response) {
		String contentType = response.headers().firstValue("Content-Type").orElse("");
		assertTrue(contentType.startsWith("application/json"), "Content-Type: " + contentType);
	}

	private static void assertNoCoordinates(JsonNode cx2) {
		for (JsonNode node : aspect(cx2, "nodes")) {
			assertFalse(node.has("x") || node.has("y") || node.has("z"), () -> "Unexpected coordinates in " + node);
		}
	}
}
