package org.ndexbio.acceptance;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.ndexbio.acceptance.Query.adjacent;
import static org.ndexbio.acceptance.Query.direct;
import static org.ndexbio.acceptance.Query.interconnect;
import static org.ndexbio.acceptance.Query.neighborhood;
import static org.ndexbio.acceptance.SampleNetwork.ANNOTATED;
import static org.ndexbio.acceptance.SampleNetwork.NODES_ONLY;
import static org.ndexbio.acceptance.SampleNetwork.NODE_SUPPORTS;
import static org.ndexbio.acceptance.SampleNetwork.NO_DECLARATIONS;
import static org.ndexbio.acceptance.SampleNetwork.NO_NODE_DECLARATIONS;
import static org.ndexbio.acceptance.SampleNetwork.QUERYNODE_ATTRIBUTES;
import static org.ndexbio.acceptance.SampleNetwork.QUERY_MODES;
import static org.ndexbio.acceptance.SampleNetwork.TRAVERSAL;
import static org.ndexbio.acceptance.SampleNetwork.UNKNOWN_NODE;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Stream;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Checks that the result of every query in {@link #cases()} is the one stored in
 * src/test/resources/acceptance/expected, so that a change in the code that changes a
 * result is noticed.
 *
 * The whole result is compared, in the form given by {@link CxResult#canonical()}. The stored
 * results are what the service returned when they were recorded. They say what the result was,
 * not that it was right: {@link QueryAcceptanceTest} is where results are checked against what
 * they should be.
 *
 * When a change in a result is intended, review the difference the test reports and record the
 * results again with
 *
 * <pre>mvn test -Dtest=QueryRegressionTest -DupdateExpected=true</pre>
 *
 * src/test/resources/acceptance/README.md explains how to add a network or a query.
 */
@Timeout(60)
public class QueryRegressionTest {

	static final Path EXPECTED = QueryService.NETWORKS.resolve("acceptance").resolve("expected");

	/** Set to record the results instead of comparing them. */
	private static final boolean UPDATE = Boolean.getBoolean("updateExpected");

	private static final String HOW_TO_UPDATE = "If the change is intended, review it and record the results again with: "
			+ "mvn test -Dtest=QueryRegressionTest -DupdateExpected=true";

	private static QueryService service;

	/** A query on a network. Its result is stored in a file named after both. */
	record Case(SampleNetwork network, Query query) {

		Path expectedFile() {
			return EXPECTED.resolve(network.label()).resolve(query.label() + ".json");
		}

		@Override
		public String toString() {
			return network.label() + "/" + query.label();
		}
	}

	static List<Case> cases() {
		List<Case> cases = new ArrayList<>();

		// The four queries pictured in the help of the NDEx web application, and the two depths.
		add(cases, QUERY_MODES,
				neighborhood(1, "B"), adjacent(1, "B"), direct("A", "B"), interconnect("A", "B"),
				neighborhood(2, "E"), adjacent(2, "E"),
				// The neighborhood of B has 7 edges, there are 3 edges between A, B and C,
				// and the interconnect query on A and B returns 6 edges.
				neighborhood(1, "B").truncatedAt(3), neighborhood(1, "B").failingOver(3), neighborhood(1, "B").failingOver(7),
				direct("A", "B", "C").truncatedAt(1), direct("A", "B", "C").failingOver(1),
				interconnect("A", "B").truncatedAt(4), interconnect("A", "B").failingOver(4), interconnect("A", "B").failingOver(6));
		addCx2(cases, QUERY_MODES,
				neighborhood(1, "B").keepingCoordinates(), direct("A", "B").keepingCoordinates(),
				interconnect("A", "B").keepingCoordinates());
		// A query node id that is not in the network, next to query nodes that are, and on its own.
		add(cases, QUERY_MODES,
				neighborhood(1, "B", UNKNOWN_NODE), direct("A", "B", UNKNOWN_NODE), interconnect("A", "B", UNKNOWN_NODE),
				neighborhood(1, UNKNOWN_NODE), direct(UNKNOWN_NODE), interconnect(UNKNOWN_NODE));

		// Self loops, parallel edges, an isolated node, two components, and nodes 2 and 3 steps away.
		add(cases, TRAVERSAL,
				neighborhood(1, "Q1"), adjacent(1, "Q1"), neighborhood(2, "Q1"), adjacent(2, "Q1"),
				neighborhood(2, "U"), adjacent(2, "U"),
				neighborhood(1, "ISO"), neighborhood(1, "X"), neighborhood(1, "Q1", "X"),
				direct("Q1", "Q2"), interconnect("Q1", "Q2"), direct("Q1", "X"), interconnect("Q1", "X"),
				// The interconnect query on Q1 and Q2 returns 13 edges: 11 that touch a query node
				// and 2 that only join linking nodes.
				// The last of them is the last edge of the network.
				interconnect("Q1", "Q2").truncatedAt(5), interconnect("Q1", "Q2").truncatedAt(11),
				interconnect("Q1", "Q2").truncatedAt(12), interconnect("Q1", "Q2").failingOver(11),
				interconnect("Q1", "Q2").failingOver(12), interconnect("Q1", "Q2").failingOver(13));

		// Attributes of every type, citations, supports, function terms and visual properties
		// of single nodes and edges, which have to follow the nodes and edges of the result.
		add(cases, ANNOTATED,
				neighborhood(1, "Beta"), neighborhood(1, "Gamma"), neighborhood(1, "Delta"), adjacent(1, "Alpha"),
				direct("Alpha", "Beta"), interconnect("Beta", "Gamma"),
				// Alpha has a support, and in this result only the support refers to the citation of that support.
				direct("Alpha"));
		addCx2(cases, ANNOTATED, neighborhood(1, "Gamma").keepingCoordinates());

		add(cases, NODES_ONLY, neighborhood(1, "Solo1"), direct("Solo1", "Solo2"), interconnect("Solo1", "Solo2"));

		// Networks that are stored in CX2 only.
		add(cases, QUERYNODE_ATTRIBUTES, neighborhood(1, "A"), direct("A", "B"), interconnect("A", "F"));
		add(cases, NODE_SUPPORTS, neighborhood(1, "B"), interconnect("A", "B"));
		add(cases, NO_NODE_DECLARATIONS, neighborhood(1, "B"), direct("A", "B"), interconnect("A", "B"));
		add(cases, NO_DECLARATIONS, neighborhood(1, "B"), direct("A", "B"), interconnect("A", "B"));

		return cases;
	}

	/** Adds each query in every format the network is stored in. */
	private static void add(List<Case> cases, SampleNetwork network, Query... queries) {
		for (Query query : queries) {
			for (Format format : network.formats())
				cases.add(new Case(network, query.as(format)));
		}
	}

	private static void addCx2(List<Case> cases, SampleNetwork network, Query... queries) {
		for (Query query : queries)
			cases.add(new Case(network, query.as(Format.CX2)));
	}

	@BeforeAll
	static void startService() throws Exception {
		service = QueryService.start();
	}

	@AfterAll
	static void stopService() throws Exception {
		if (service != null)
			service.close();
	}

	@ParameterizedTest(name = "{0}")
	@MethodSource("cases")
	public void testResultIsUnchanged(Case testCase) throws Exception {
		String actual = service.run(testCase.network(), testCase.query()).canonical();
		Path file = testCase.expectedFile();

		if (UPDATE) {
			Files.createDirectories(file.getParent());
			Files.writeString(file, actual, StandardCharsets.UTF_8);
			return;
		}
		assertTrue(Files.exists(file), () -> "There is no expected result " + file + ". Check the result and record it with: "
				+ "mvn test -Dtest=QueryRegressionTest -DupdateExpected=true");
		String expected = Files.readString(file, StandardCharsets.UTF_8).replace("\r\n", "\n");
		assertEquals(expected, actual, () -> "The result of " + testCase + " is not the one in " + file + ". " + HOW_TO_UPDATE);
	}

	/**
	 * A file that no case reads would stay unnoticed when a case is renamed or removed, and would
	 * look like a result that is checked. Recording the results removes such files.
	 */
	@Test
	public void testEveryExpectedResultBelongsToACase() throws IOException {
		Set<Path> ofCases = new TreeSet<>();
		for (Case testCase : cases())
			assertTrue(ofCases.add(testCase.expectedFile()), () -> "Two cases are named " + testCase);

		Set<Path> withoutCase = new TreeSet<>();
		if (Files.isDirectory(EXPECTED)) {
			try (Stream<Path> files = Files.walk(EXPECTED)) {
				files.filter(Files::isRegularFile).filter(file -> !ofCases.contains(file)).forEach(withoutCase::add);
			}
		}
		if (UPDATE) {
			for (Path file : withoutCase)
				Files.delete(file);
			return;
		}
		assertEquals(Set.of(), withoutCase, "Expected results that no case reads. Delete them, or restore their cases.");
	}
}
