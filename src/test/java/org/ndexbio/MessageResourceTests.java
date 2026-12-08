package org.ndexbio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.io.ByteArrayInputStream;
import java.io.File;
import java.util.UUID;

import org.jboss.resteasy.mock.MockDispatcherFactory;
import org.jboss.resteasy.mock.MockHttpRequest;
import org.jboss.resteasy.mock.MockHttpResponse;
import org.jboss.resteasy.spi.Dispatcher;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.ndexbio.cx2.aspect.element.core.Cx2Network;
import org.ndexbio.cx2.aspect.element.core.CxNode;

import jakarta.ws.rs.core.MediaType;

/**
 * Tests the REST endpoints through RESTEasy's in-memory dispatcher, so that the
 * request is bound to the resource method the same way it is on the server.
 */
public class MessageResourceTests {

	private static final UUID NETWORK_ID = NetworkQueryManagerTest.NETWORK_ID;
	private static final long NODE_B = 157L;

	private static Dispatcher dispatcher;

	@BeforeAll
	public static void setUp() {
		File file = new File("src" + File.separator + "test" + File.separator + "resources");
		NetworkQueryManager.setDataFilePathPrefix(file.getAbsolutePath() + File.separator);

		dispatcher = MockDispatcherFactory.createDispatcher();
		dispatcher.getRegistry().addSingletonResource(new MessageResource());
	}

	@AfterAll
	public static void tearDown() {
		NetworkQueryManager.setDataFilePathPrefix(NetworkQueryManagerTest.ORIG_PATH_PREFIX);
	}

	/**
	 * Both query endpoints must keep node coordinates in CX2 output when asked to,
	 * under the correct parameter name and under the misspelled name that older
	 * callers send.
	 */
	@ParameterizedTest(name = "{0}?{1}=true keeps coordinates")
	@CsvSource({
		"query, preserveCoordinates",
		"query, perserveCoordinates",
		"interconnectquery, preserveCoordinates",
		"interconnectquery, perserveCoordinates"
	})
	public void testCoordinatesKeptWhenRequested(String endpoint, String parameter) throws Exception {
		CxNode node = queryCX2(endpoint, "&" + parameter + "=true").getNodes().get(NODE_B);

		assertNotNull(node.getX(), "x coordinate");
		assertNotNull(node.getY(), "y coordinate");
		assertEquals(-70.0, node.getX(), 0.01);
		assertEquals(42.0, node.getY(), 0.01);
	}

	@ParameterizedTest(name = "{0} removes coordinates by default")
	@CsvSource({ "query", "interconnectquery" })
	public void testCoordinatesRemovedByDefault(String endpoint) throws Exception {
		CxNode node = queryCX2(endpoint, "").getNodes().get(NODE_B);

		assertNull(node.getX(), "x coordinate");
		assertNull(node.getY(), "y coordinate");
	}

	@ParameterizedTest(name = "{0}?{1}=false removes coordinates")
	@CsvSource({
		"query, preserveCoordinates",
		"query, perserveCoordinates",
		"interconnectquery, preserveCoordinates",
		"interconnectquery, perserveCoordinates"
	})
	public void testCoordinatesRemovedWhenParameterIsFalse(String endpoint, String parameter) throws Exception {
		CxNode node = queryCX2(endpoint, "&" + parameter + "=false").getNodes().get(NODE_B);

		assertNull(node.getX(), "x coordinate");
		assertNull(node.getY(), "y coordinate");
	}

	/** Posts a CX2 query that starts at node B and returns the parsed result. */
	private static Cx2Network queryCX2(String endpoint, String extraQueryString) throws Exception {
		MockHttpRequest request = MockHttpRequest
				.post("/v1/network/" + NETWORK_ID + "/" + endpoint + "?outputCX2=true" + extraQueryString)
				.contentType(MediaType.APPLICATION_JSON_TYPE)
				.content(("{\"nodeIds\":[" + NODE_B + "],\"searchDepth\":1}").getBytes("UTF-8"));
		MockHttpResponse response = new MockHttpResponse();

		dispatcher.invoke(request, response);

		assertEquals(200, response.getStatus());
		return new Cx2Network(new ByteArrayInputStream(response.getOutput()));
	}
}
