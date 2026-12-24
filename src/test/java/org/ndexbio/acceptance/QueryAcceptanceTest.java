package org.ndexbio.acceptance;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.ndexbio.acceptance.Query.adjacent;
import static org.ndexbio.acceptance.Query.direct;
import static org.ndexbio.acceptance.Query.interconnect;
import static org.ndexbio.acceptance.Query.neighborhood;
import static org.ndexbio.acceptance.SampleNetwork.ANNOTATED;
import static org.ndexbio.acceptance.SampleNetwork.NODES_ONLY;
import static org.ndexbio.acceptance.SampleNetwork.QUERY_MODES;
import static org.ndexbio.acceptance.SampleNetwork.TRAVERSAL;
import static org.ndexbio.acceptance.SampleNetwork.UNKNOWN_NODE;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Checks what each type of query returns against results that were worked out by hand from
 * what the query is meant to do, not copied from what the service returned.
 *
 * The first group are the examples that the "Network Query Modes" help of the NDEx web
 * application shows to users. The others use networks made to tell apart the rules of the
 * queries where the example network can't.
 *
 * Every test runs in CX1 and CX2, over HTTP on the service as it is deployed.
 * {@link QueryRegressionTest} compares whole results, including everything that is not checked here.
 */
@Timeout(60)
public class QueryAcceptanceTest {

	private static final ObjectMapper MAPPER = new ObjectMapper();

	private static QueryService service;

	@BeforeAll
	static void startService() throws Exception {
		service = QueryService.start();
	}

	@AfterAll
	static void stopService() throws Exception {
		if (service != null)
			service.close();
	}

	// ---------------------------------------------------------------- the "Network Query Modes" examples

	/**
	 * The example network of the help: A, B, C, D, E and F, joined by
	 * A-B, A-C, A-F, B-C, B-E, B-F, C-D and C-F. The expectations below are read off the
	 * pictures of the help, so first check that the network that is queried is that one.
	 */
	@ParameterizedTest
	@EnumSource(Format.class)
	public void testExampleNetworkIsTheOnePictured(Format format) throws Exception {
		Path aspects = QueryService.NETWORKS.resolve(QUERY_MODES.uuid()).resolve(format == Format.CX1 ? "aspects" : "aspects_cx2");
		String idField = format == Format.CX1 ? "@id" : "id";

		Set<String> nodes = new TreeSet<>();
		for (JsonNode node : MAPPER.readTree(Files.readString(aspects.resolve("nodes")))) {
			String name = (format == Format.CX1 ? node : node.path("v")).path("n").asText();
			assertEquals(name, QUERY_MODES.nodeName(node.get(idField).asLong()));
			nodes.add(name);
		}
		List<JsonNode> edges = new ArrayList<>();
		MAPPER.readTree(Files.readString(aspects.resolve("edges"))).forEach(edges::add);

		assertEquals(names("A B C D E F"), nodes);
		assertEquals(sorted("A-B A-C A-F B-C B-E B-F C-D C-F"), connections(QUERY_MODES, edges));
	}

	/** "Returns all the nodes connected to the query term(s) and all edges between these nodes." */
	@ParameterizedTest
	@EnumSource(Format.class)
	public void testNeighborhoodExample(Format format) throws Exception {
		CxResult result = service.run(QUERY_MODES, neighborhood(1, "B").as(format));

		assertExample(result, "A B C E F", "A-B A-C A-F B-C B-E B-F C-F", "B");
	}

	/** "Returns all nodes connected to the query term(s) and only the edges between these nodes and the query term(s)." */
	@ParameterizedTest
	@EnumSource(Format.class)
	public void testAdjacentExample(Format format) throws Exception {
		CxResult result = service.run(QUERY_MODES, adjacent(1, "B").as(format));

		assertExample(result, "A B C E F", "A-B B-C B-E B-F", "B");
	}

	/** "Returns all edges between the query terms. Querying for A and B returns only the connection between them." */
	@ParameterizedTest
	@EnumSource(Format.class)
	public void testDirectExample(Format format) throws Exception {
		CxResult result = service.run(QUERY_MODES, direct("A", "B").as(format));

		assertExample(result, "A B", "A-B", "A B");
	}

	/** "Returns all edges connecting the query terms and including up to one intermediate node." */
	@ParameterizedTest
	@EnumSource(Format.class)
	public void testInterconnectExample(Format format) throws Exception {
		CxResult result = service.run(QUERY_MODES, interconnect("A", "B").as(format));

		// C and F each connect A and B. E is connected to B only and D to neither.
		assertExample(result, "A B C F", "A-B A-C A-F B-C B-F C-F", "A B");
	}

	/**
	 * "1-step and 2-step indicate the depth of the traversal query and only apply to Neighborhood
	 * and Adjacent queries." The help has no picture of a 2-step query. From E, one step reaches
	 * B and a second step reaches A, C and F. D is three steps away.
	 */
	@ParameterizedTest
	@EnumSource(Format.class)
	public void testTwoStepQueriesOnExampleNetwork(Format format) throws Exception {
		CxResult neighborhood = service.run(QUERY_MODES, neighborhood(2, "E").as(format));
		assertExample(neighborhood, "A B C E F", "A-B A-C A-F B-C B-E B-F C-F", "E");

		// Adjacent keeps the edges that were walked: E to B, then B to its neighbors.
		CxResult adjacent = service.run(QUERY_MODES, adjacent(2, "E").as(format));
		assertExample(adjacent, "A B C E F", "A-B B-C B-E B-F", "E");
	}

	// ---------------------------------------------------------------- the rules, on the traversal network

	/*
	 * The traversal network. Edges are written source > target.
	 *
	 *   101 Q1 > Q2    102 Q2 > Q1                       Q1 and Q2 are joined in both directions
	 *   109 Q1 > Q1    110 L > L                         self loops
	 *   103 Q1 > L     104 L > Q2                        L joins Q1 and Q2
	 *   114 Q1 > M     115 M > Q1     116 Q2 > M         M joins them too, with two edges to Q1
	 *   117 Q1 > N     118 Q2 > N     119 N > Q1         and so does N
	 *   120 L > M                                        an edge between two of the joining nodes
	 *   105 Q1 > S     106 S > Q1                        S is joined to Q1 only, by two edges
	 *   107 S > T      112 S > V      113 T > V          T and V are 2 steps from Q1
	 *   108 T > U                                        U is 3 steps from Q1
	 *   111 X > Y                                        a second component
	 *   ISO                                              a node without edges
	 */

	/** Every edge among Q1 and its neighbors is returned, including self loops and both edges of a parallel pair. */
	@ParameterizedTest
	@EnumSource(Format.class)
	public void testNeighborhoodReturnsEveryEdgeAmongTheNodesFound(Format format) throws Exception {
		CxResult result = service.run(TRAVERSAL, neighborhood(1, "Q1").as(format));

		assertResult(result, TRAVERSAL, "Q1 Q2 L S M N",
				Set.of(101L, 102L, 103L, 104L, 105L, 106L, 109L, 110L, 114L, 115L, 116L, 117L, 118L, 119L, 120L), "Q1");
	}

	/** Only the edges that touch Q1 are returned: not L > Q2, L > L, Q2 > M, Q2 > N or L > M. */
	@ParameterizedTest
	@EnumSource(Format.class)
	public void testAdjacentReturnsOnlyEdgesOfTheQueryNode(Format format) throws Exception {
		CxResult result = service.run(TRAVERSAL, adjacent(1, "Q1").as(format));

		assertResult(result, TRAVERSAL, "Q1 Q2 L S M N", Set.of(101L, 102L, 103L, 105L, 106L, 109L, 114L, 115L, 117L, 119L), "Q1");
	}

	/** Two steps reach T and V through S, but not U. Every edge among the nodes found is returned, T > V included. */
	@ParameterizedTest
	@EnumSource(Format.class)
	public void testTwoStepNeighborhood(Format format) throws Exception {
		CxResult result = service.run(TRAVERSAL, neighborhood(2, "Q1").as(format));

		assertResult(result, TRAVERSAL, "Q1 Q2 L S T V M N",
				Set.of(101L, 102L, 103L, 104L, 105L, 106L, 107L, 109L, 110L, 112L, 113L, 114L, 115L, 116L, 117L, 118L, 119L, 120L), "Q1");
	}

	/**
	 * The same nodes as the 2-step neighborhood, with the edges that were walked: those of Q1,
	 * then those of its neighbors. T > V joins two nodes that were reached in the second step,
	 * so it was not walked.
	 */
	@ParameterizedTest
	@EnumSource(Format.class)
	public void testTwoStepAdjacent(Format format) throws Exception {
		CxResult result = service.run(TRAVERSAL, adjacent(2, "Q1").as(format));

		assertResult(result, TRAVERSAL, "Q1 Q2 L S T V M N",
				Set.of(101L, 102L, 103L, 104L, 105L, 106L, 107L, 109L, 110L, 112L, 114L, 115L, 116L, 117L, 118L, 119L, 120L), "Q1");
	}

	/** From U, T is one step away and S and V two. S > V joins two nodes of the second step. */
	@ParameterizedTest
	@EnumSource(Format.class)
	public void testTwoStepQueriesFromTheEndOfAChain(Format format) throws Exception {
		assertResult(service.run(TRAVERSAL, neighborhood(2, "U").as(format)), TRAVERSAL, "S T U V", Set.of(107L, 108L, 112L, 113L), "U");
		assertResult(service.run(TRAVERSAL, adjacent(2, "U").as(format)), TRAVERSAL, "S T U V", Set.of(107L, 108L, 113L), "U");
	}

	@ParameterizedTest
	@EnumSource(Format.class)
	public void testNeighborhoodOfANodeWithoutEdgesIsTheNode(Format format) throws Exception {
		assertResult(service.run(TRAVERSAL, neighborhood(1, "ISO").as(format)), TRAVERSAL, "ISO", Set.of(), "ISO");
	}

	/** Query nodes in different components each bring their own neighborhood. */
	@ParameterizedTest
	@EnumSource(Format.class)
	public void testNeighborhoodOfQueryNodesInTwoComponents(Format format) throws Exception {
		assertResult(service.run(TRAVERSAL, neighborhood(1, "X").as(format)), TRAVERSAL, "X Y", Set.of(111L), "X");

		assertResult(service.run(TRAVERSAL, neighborhood(1, "Q1", "X").as(format)), TRAVERSAL, "Q1 Q2 L S M N X Y",
				Set.of(101L, 102L, 103L, 104L, 105L, 106L, 109L, 110L, 111L, 114L, 115L, 116L, 117L, 118L, 119L, 120L), "Q1 X");
	}

	/** Both edges between Q1 and Q2 are returned, and the self loop of Q1, which is an edge between query nodes. */
	@ParameterizedTest
	@EnumSource(Format.class)
	public void testDirectReturnsEveryEdgeBetweenQueryNodes(Format format) throws Exception {
		assertResult(service.run(TRAVERSAL, direct("Q1", "Q2").as(format)), TRAVERSAL, "Q1 Q2", Set.of(101L, 102L, 109L), "Q1 Q2");
	}

	/**
	 * L, M and N each join Q1 and Q2, so they are returned with their edges to the query nodes
	 * and the edges among themselves (L > L and L > M). S is left out: its two edges both go to
	 * Q1, and a node counts as joining only when it touches two different query nodes.
	 */
	@ParameterizedTest
	@EnumSource(Format.class)
	public void testInterconnectKeepsNodesThatJoinTwoQueryNodes(Format format) throws Exception {
		CxResult result = service.run(TRAVERSAL, interconnect("Q1", "Q2").as(format));

		assertResult(result, TRAVERSAL, "Q1 Q2 L M N",
				Set.of(101L, 102L, 103L, 104L, 109L, 110L, 114L, 115L, 116L, 117L, 118L, 119L, 120L), "Q1 Q2");
	}

	/** Q1 and X are in different components. Both are returned, with nothing between them but the self loop of Q1. */
	@ParameterizedTest
	@EnumSource(Format.class)
	public void testQueryNodesThatAreNotConnected(Format format) throws Exception {
		assertResult(service.run(TRAVERSAL, direct("Q1", "X").as(format)), TRAVERSAL, "Q1 X", Set.of(109L), "Q1 X");
		assertResult(service.run(TRAVERSAL, interconnect("Q1", "X").as(format)), TRAVERSAL, "Q1 X", Set.of(109L), "Q1 X");
	}

	// ---------------------------------------------------------------- the edge limit of the interconnect query

	/*
	 * The interconnect query on Q1 and Q2 returns 13 edges. 11 of them touch Q1 or Q2. The other
	 * two, L > L (110) and L > M (120), join the nodes between them and are added last. 120 is the
	 * last edge of the network.
	 */
	private static final Set<Long> EDGES_OF_Q1_AND_Q2 = Set.of(101L, 102L, 103L, 104L, 109L, 114L, 115L, 116L, 117L, 118L, 119L);

	/**
	 * A result that is cut at the limit has that many edges, the nodes they join, and says that
	 * it was cut. A result of exactly the limit is complete and does not say so.
	 */
	@ParameterizedTest
	@EnumSource(Format.class)
	public void testInterconnectResultIsCutAtTheEdgeLimit(Format format) throws Exception {
		// The limit is reached among the edges of the query nodes. The first 5 of them are kept.
		CxResult result = service.run(TRAVERSAL, interconnect("Q1", "Q2").truncatedAt(5).as(format));
		assertResult(result, TRAVERSAL, "Q1 Q2 L", Set.of(101L, 102L, 103L, 104L, 109L), "Q1 Q2");
		assertEquals("true", result.networkAttribute("EdgeLimitExceeded"));

		// The limit is reached by the edges of the query nodes, so none of the other two is added.
		result = service.run(TRAVERSAL, interconnect("Q1", "Q2").truncatedAt(11).as(format));
		assertResult(result, TRAVERSAL, "Q1 Q2 L M N", EDGES_OF_Q1_AND_Q2, "Q1 Q2");
		assertEquals("true", result.networkAttribute("EdgeLimitExceeded"));

		// The limit is reached by the last edge of the network.
		result = service.run(TRAVERSAL, interconnect("Q1", "Q2").truncatedAt(12).as(format));
		assertResult(result, TRAVERSAL, "Q1 Q2 L M N", with(EDGES_OF_Q1_AND_Q2, 110L), "Q1 Q2");
		assertEquals("true", result.networkAttribute("EdgeLimitExceeded"));

		result = service.run(TRAVERSAL, interconnect("Q1", "Q2").truncatedAt(13).as(format));
		assertResult(result, TRAVERSAL, "Q1 Q2 L M N", with(EDGES_OF_Q1_AND_Q2, 110L, 120L), "Q1 Q2");
		assertEquals(null, result.networkAttribute("EdgeLimitExceeded"));
	}

	/** The same limits when the caller asks for an error instead of a result that is cut. */
	@ParameterizedTest
	@EnumSource(Format.class)
	public void testInterconnectOverTheEdgeLimitIsAnError(Format format) throws Exception {
		for (int limit : List.of(5, 11, 12)) {
			CxResult result = service.run(TRAVERSAL, interconnect("Q1", "Q2").failingOver(limit).as(format));

			assertEquals("EdgeLimitExceeded", result.error(), "limit " + limit);
			assertTrue(result.edgeIds().size() <= limit, () -> "The failed result has more edges than the limit: " + result.edgeIds());
		}

		CxResult result = service.run(TRAVERSAL, interconnect("Q1", "Q2").failingOver(13).as(format));
		assertResult(result, TRAVERSAL, "Q1 Q2 L M N", with(EDGES_OF_Q1_AND_Q2, 110L, 120L), "Q1 Q2");
	}

	/** On the example network the query on A and B returns 6 edges. With a limit of 4 it returns 4. */
	@ParameterizedTest
	@EnumSource(Format.class)
	public void testInterconnectExampleIsCutAtTheEdgeLimit(Format format) throws Exception {
		CxResult result = service.run(QUERY_MODES, interconnect("A", "B").truncatedAt(4).as(format));

		assertTrue(result.isSuccess(), () -> "The query failed: " + result.error());
		assertEquals(4, result.edgeIds().size(), () -> "edges " + result.edgeIds());
		assertEquals("true", result.networkAttribute("EdgeLimitExceeded"));
	}

	// ---------------------------------------------------------------- what belongs to nodes and edges

	/*
	 * The annotated network: 11 Alpha > Beta, 12 Beta > Alpha, 13 Alpha > Gamma, 14 Delta > Alpha.
	 *
	 *   citations     1: nodes Beta and Gamma, edges 11 and 14    2: node Delta, edge 13
	 *                 3: edges 11 and 14                          4: nothing
	 *   supports      1: node Alpha    2: node Delta, edge 12     3: edge 12    4: nothing
	 *                 Supports 1 and 3 refer to citations 1 and 3. Supports 2 and 4 refer to none.
	 *   function terms on Gamma and Delta
	 *   visual properties of their own on nodes Alpha and Delta and on edges 13 and 14
	 */

	/** The result is Alpha, Beta and edges 11 and 12. Only what refers to them comes with them. */
	@ParameterizedTest
	@EnumSource(Format.class)
	public void testAnnotationsFollowNodesAndEdges(Format format) throws Exception {
		CxResult result = service.run(ANNOTATED, neighborhood(1, "Beta").as(format));

		assertResult(result, ANNOTATED, "Alpha Beta", Set.of(11L, 12L), "Beta");
		assertEquals(Set.of(2L), result.longs("nodeCitations", "po"), "nodes with citations");
		assertEquals(Set.of(11L), result.longs("edgeCitations", "po"), "edges with citations");
		assertEquals(Set.of(1L, 3L), result.longs("citations", "@id"), "citations");
		assertEquals(Set.of(1L), result.longs("nodeSupports", "po"), "nodes with supports");
		assertEquals(Set.of(12L), result.longs("edgeSupports", "po"), "edges with supports");
		assertEquals(Set.of(1L, 2L, 3L), result.longs("supports", "@id"), "supports");
		assertEquals(Set.of(), result.longs("functionTerms", "po"), "nodes with function terms");
		assertEquals(Set.of(ANNOTATED.nodeId("Alpha")), elementsWithOwnVisualProperties(result, format, "nodes"));
		assertEquals(Set.of(), elementsWithOwnVisualProperties(result, format, "edges"));
	}

	/** The result is Alpha, Gamma and edge 13. */
	@ParameterizedTest
	@EnumSource(Format.class)
	public void testAnnotationsFollowNodesAndEdgesOfAnotherQuery(Format format) throws Exception {
		CxResult result = service.run(ANNOTATED, neighborhood(1, "Gamma").as(format));

		assertResult(result, ANNOTATED, "Alpha Gamma", Set.of(13L), "Gamma");
		assertEquals(Set.of(3L), result.longs("nodeCitations", "po"), "nodes with citations");
		assertEquals(Set.of(13L), result.longs("edgeCitations", "po"), "edges with citations");
		assertEquals(Set.of(1L, 2L), result.longs("citations", "@id"), "citations");
		assertEquals(Set.of(1L), result.longs("nodeSupports", "po"), "nodes with supports");
		assertEquals(Set.of(), result.longs("edgeSupports", "po"), "edges with supports");
		assertEquals(Set.of(1L), result.longs("supports", "@id"), "supports");
		assertEquals(Set.of(3L), result.longs("functionTerms", "po"), "nodes with function terms");
		assertEquals(Set.of(ANNOTATED.nodeId("Alpha")), elementsWithOwnVisualProperties(result, format, "nodes"));
		assertEquals(Set.of(13L), elementsWithOwnVisualProperties(result, format, "edges"));
	}

	/**
	 * The result is Alpha alone. Support 1 comes with Alpha, and citation 1 comes with the support,
	 * which refers to it. No node or edge of the result is linked to that citation.
	 */
	@ParameterizedTest
	@EnumSource(Format.class)
	public void testCitationOfASupportComesWithTheSupport(Format format) throws Exception {
		CxResult result = service.run(ANNOTATED, direct("Alpha").as(format));

		assertResult(result, ANNOTATED, "Alpha", Set.of(), "Alpha");
		assertEquals(Set.of(), result.longs("nodeCitations", "po"), "nodes with citations");
		assertEquals(Set.of(), result.longs("edgeCitations", "po"), "edges with citations");
		assertEquals(Set.of(1L), result.longs("nodeSupports", "po"), "nodes with supports");
		assertEquals(Set.of(1L), result.longs("supports", "@id"), "supports");
		assertEquals(Set.of(1L), result.longs("supports", "citation"), "citations that the supports refer to");
		assertEquals(Set.of(1L), result.longs("citations", "@id"), "citations");
	}

	/**
	 * The annotated network is itself a saved query result, with the provenance of the query
	 * that made it. The result must name the network that was queried now, once.
	 */
	@ParameterizedTest
	@EnumSource(Format.class)
	public void testProvenanceIsOfTheCurrentQuery(Format format) throws Exception {
		CxResult result = service.run(ANNOTATED, direct("Alpha", "Beta").as(format));

		assertEquals(ANNOTATED.uuid(), result.networkAttribute("prov:wasDerivedFrom"));
		// CX2 results also give the depth, so only the parts that both formats have are checked.
		String generatedBy = result.networkAttribute("prov:wasGeneratedBy");
		assertTrue(generatedBy.startsWith("NDEx Direct Query/v1.1 (") && generatedBy.endsWith("Query terms=\"Alpha Beta\")"),
				() -> "prov:wasGeneratedBy is " + generatedBy);
		if (format == Format.CX1) {
			for (String name : List.of("prov:wasDerivedFrom", "prov:wasGeneratedBy")) {
				assertEquals(1, result.elements("networkAttributes").stream().filter(a -> a.path("n").asText().equals(name)).count(), name);
			}
		}
	}

	// ---------------------------------------------------------------- a network without edges

	@ParameterizedTest
	@EnumSource(Format.class)
	public void testQueriesOnANetworkWithoutEdges(Format format) throws Exception {
		assertResult(service.run(NODES_ONLY, neighborhood(1, "Solo1").as(format)), NODES_ONLY, "Solo1", Set.of(), "Solo1");
		assertResult(service.run(NODES_ONLY, direct("Solo1", "Solo2").as(format)), NODES_ONLY, "Solo1 Solo2", Set.of(), "Solo1 Solo2");
		assertResult(service.run(NODES_ONLY, interconnect("Solo1", "Solo2").as(format)), NODES_ONLY, "Solo1 Solo2", Set.of(), "Solo1 Solo2");
	}

	// ---------------------------------------------------------------- query nodes that the network does not have

	/**
	 * A query node id that is not a node of the network is left out of the query. The result is
	 * the one of the other query nodes: no node, no attribute and no count in the metadata stands
	 * for the id. That nothing in a result refers to a node which is not in it, and that the
	 * metadata counts the nodes which are, is checked whenever a result is read, see {@link CxResult}.
	 */
	@ParameterizedTest
	@EnumSource(Format.class)
	public void testQueryNodeThatIsNotInTheNetworkIsLeftOut(Format format) throws Exception {
		assertExample(service.run(QUERY_MODES, neighborhood(1, "B", UNKNOWN_NODE).as(format)),
				"A B C E F", "A-B A-C A-F B-C B-E B-F C-F", "B");
		assertExample(service.run(QUERY_MODES, adjacent(1, "B", UNKNOWN_NODE).as(format)), "A B C E F", "A-B B-C B-E B-F", "B");
		assertExample(service.run(QUERY_MODES, direct("A", "B", UNKNOWN_NODE).as(format)), "A B", "A-B", "A B");
		assertExample(service.run(QUERY_MODES, interconnect("A", "B", UNKNOWN_NODE).as(format)),
				"A B C F", "A-B A-C A-F B-C B-F C-F", "A B");
	}

	/**
	 * When none of the query nodes is in the network, the result has no nodes, no edges and no
	 * query nodes. It is not an error, and it is still a result of that network, with its provenance.
	 */
	@ParameterizedTest
	@EnumSource(Format.class)
	public void testQueryForNodesThatAreNotInTheNetworkHasNoNodes(Format format) throws Exception {
		for (Query query : List.of(neighborhood(1, UNKNOWN_NODE), adjacent(1, UNKNOWN_NODE), direct(UNKNOWN_NODE), interconnect(UNKNOWN_NODE))) {
			CxResult result = service.run(QUERY_MODES, query.as(format));

			assertTrue(result.isSuccess(), () -> query.label() + " failed: " + result.error());
			assertEquals(Set.of(), result.nodeIds(), () -> "nodes of " + query.label());
			assertEquals(Set.of(), result.edgeIds(), () -> "edges of " + query.label());
			assertEquals(Set.of(), result.queryNodeIds(), () -> "query nodes of " + query.label());
			assertEquals(QUERY_MODES.uuid(), result.networkAttribute("prov:wasDerivedFrom"), query.label());
		}
	}

	/**
	 * A query without query nodes, which is also what a search that finds nothing comes to, is
	 * answered with an empty network: a document without aspects. It has to be a document of the
	 * format that was asked for, which is checked when the result is read.
	 */
	@ParameterizedTest
	@EnumSource(Format.class)
	public void testQueryWithoutQueryNodesIsAnEmptyNetwork(Format format) throws Exception {
		for (Query query : List.of(neighborhood(1), adjacent(1), direct(), interconnect())) {
			CxResult result = service.run(QUERY_MODES, query.as(format));

			assertTrue(result.isSuccess(), () -> query.label() + " failed: " + result.error());
			assertEquals(Set.of(), result.aspectNames(), () -> "aspects of " + query.label());
		}
	}

	// ---------------------------------------------------------------- helpers

	/**
	 * Checks a result on the example network the way the help pictures it.
	 * @param nodes the names of the blue and orange nodes.
	 * @param connections the blue edges, each as the names of the two nodes it joins.
	 * @param queryNodes the names of the orange nodes.
	 */
	private static void assertExample(CxResult result, String nodes, String connections, String queryNodes) {
		assertTrue(result.isSuccess(), () -> "The query failed: " + result.error());
		assertEquals(ids(QUERY_MODES, nodes), result.nodeIds(), "nodes");
		assertEquals(sorted(connections), connections(QUERY_MODES, result.elements("edges")), "edges");
		assertEquals(ids(QUERY_MODES, queryNodes), result.queryNodeIds(), "query nodes");
	}

	private static void assertResult(CxResult result, SampleNetwork network, String nodes, Set<Long> edgeIds, String queryNodes) {
		assertTrue(result.isSuccess(), () -> "The query failed: " + result.error());
		assertEquals(ids(network, nodes), result.nodeIds(), "nodes");
		assertEquals(new TreeSet<>(edgeIds), result.edgeIds(), "edges");
		assertEquals(ids(network, queryNodes), result.queryNodeIds(), "query nodes");
	}

	private static Set<Long> with(Set<Long> ids, Long... more) {
		Set<Long> all = new TreeSet<>(ids);
		all.addAll(List.of(more));
		return all;
	}

	private static Set<String> names(String names) {
		return new TreeSet<>(List.of(names.split(" ")));
	}

	private static List<String> sorted(String items) {
		return List.of(items.split(" ")).stream().sorted().toList();
	}

	private static Set<Long> ids(SampleNetwork network, String nodeNames) {
		Set<Long> ids = new TreeSet<>();
		for (String name : nodeNames.split(" "))
			ids.add(network.nodeId(name));
		return ids;
	}

	/** Each edge as the names of the nodes it joins, in alphabetical order, whatever its direction. */
	private static List<String> connections(SampleNetwork network, List<JsonNode> edges) {
		List<String> connections = new ArrayList<>();
		for (JsonNode edge : edges) {
			String source = network.nodeName(edge.get("s").asLong());
			String target = network.nodeName(edge.get("t").asLong());
			connections.add(source.compareTo(target) <= 0 ? source + "-" + target : target + "-" + source);
		}
		return connections.stream().sorted().toList();
	}

	/**
	 * The ids of the nodes or edges that have visual properties of their own in the result.
	 * @param elementType "nodes" or "edges".
	 */
	private static Set<Long> elementsWithOwnVisualProperties(CxResult result, Format format, String elementType) {
		if (format == Format.CX2)
			return result.longs(elementType.equals("nodes") ? "nodeBypasses" : "edgeBypasses", "id");
		Set<Long> ids = new TreeSet<>();
		for (JsonNode properties : result.elements("cyVisualProperties")) {
			if (properties.path("properties_of").asText().equals(elementType))
				ids.add(properties.get("applies_to").asLong());
		}
		return ids;
	}
}
