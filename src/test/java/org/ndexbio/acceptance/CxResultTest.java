package org.ndexbio.acceptance;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.opentest4j.AssertionFailedError;

import com.fasterxml.jackson.core.JsonProcessingException;

/**
 * Checks that {@link CxResult} rejects a response body that is not exactly one CX document, and
 * a result that does not agree with itself. Every acceptance and regression test reads its
 * result with CxResult, so these are the checks that all of them rely on.
 */
public class CxResultTest {

	private static final String DOCUMENT = "[{\"CXVersion\":\"2.0\",\"hasFragments\":true},{\"metaData\":[]},{\"status\":[{\"success\":true}]}]";

	@Test
	public void testDocumentIsRead() throws JsonProcessingException {
		assertTrue(new CxResult(Format.CX2, DOCUMENT).isSuccess());
		assertTrue(new CxResult(Format.CX2, DOCUMENT + "\n").isSuccess(), "white space after the document");
	}

	/** {@link CxResult#canonical()} only writes the document, so anything after it would go unnoticed. */
	@Test
	public void testAnythingAfterTheDocumentIsRejected() {
		assertThrows(JsonProcessingException.class, () -> new CxResult(Format.CX2, DOCUMENT + " {}"));
		assertThrows(JsonProcessingException.class, () -> new CxResult(Format.CX2, DOCUMENT + DOCUMENT));
	}

	@Test
	public void testDocumentThatIsCutShortIsRejected() {
		assertThrows(JsonProcessingException.class, () -> new CxResult(Format.CX2, DOCUMENT.substring(0, DOCUMENT.length() - 1)));
	}

	/** A CX1 document is not a CX2 result, and the other way around, however complete it is. */
	@Test
	public void testDocumentOfTheOtherFormatIsRejected() {
		assertRejected(Format.CX2, cx1("{\"metaData\":[]}", SUCCESS), "A CX2 document starts with its descriptor");
		assertRejected(Format.CX1, DOCUMENT, "A CX1 document starts with the number verification");
	}

	// ---------------------------------------------------------------- a result that does not agree with itself

	private static final String SUCCESS = "{\"status\":[{\"error\":\"\",\"success\":true}]}";
	private static final String NODES_7_AND_9 = "{\"nodes\":[{\"@id\":7,\"n\":\"A\"},{\"@id\":9,\"n\":\"B\"}]}";
	private static final String EDGE_3_FROM_7_TO_9 = "{\"edges\":[{\"@id\":3,\"s\":7,\"t\":9}]}";

	@Test
	public void testResultThatAgreesWithItselfIsRead() throws JsonProcessingException {
		CxResult result = new CxResult(Format.CX1, cx1("{\"metaData\":[{\"name\":\"nodes\"},{\"name\":\"edges\"}]}",
				NODES_7_AND_9, EDGE_3_FROM_7_TO_9,
				"{\"nodeAttributes\":[{\"po\":7,\"n\":\"querynode\",\"v\":\"true\",\"d\":\"boolean\"}]}",
				"{\"edgeAttributes\":[{\"po\":3,\"n\":\"weight\",\"v\":\"1\"}]}",
				"{\"nodeCitations\":[{\"po\":[7,9],\"citations\":[1]}]}", "{\"citations\":[{\"@id\":1}]}",
				"{\"nodeSupports\":[{\"po\":[7],\"supports\":[1,2]}]}",
				"{\"supports\":[{\"@id\":1,\"text\":\"with a citation\",\"citation\":1},{\"@id\":2,\"text\":\"without\",\"citation\":null}]}",
				"{\"cyVisualProperties\":[{\"properties_of\":\"nodes:default\"},{\"properties_of\":\"nodes\",\"applies_to\":9}]}",
				"{\"metaData\":[{\"name\":\"nodes\",\"elementCount\":2,\"idCounter\":9},{\"name\":\"edges\",\"elementCount\":1,\"idCounter\":3}]}",
				SUCCESS));

		assertTrue(result.isSuccess());
	}

	/** What a CX1 query on a node id that is not in the network returned: the node is flagged as a query node, and counted. */
	@Test
	public void testAttributeOfANodeThatIsNotInTheResultIsRejected() {
		String queryNodeFlag = "{\"nodeAttributes\":[{\"po\":999999,\"n\":\"querynode\",\"v\":\"true\",\"d\":\"boolean\"}]}";

		assertRejected(Format.CX1, cx1("{\"metaData\":[{\"name\":\"nodes\"}]}", "{\"nodes\":[]}", queryNodeFlag, SUCCESS),
				"The field po of nodeAttributes refers to nodes that are not in the result");
		assertRejected(Format.CX1, cx1("{\"metaData\":[{\"name\":\"nodes\"}]}", NODES_7_AND_9, queryNodeFlag, SUCCESS),
				"The field po of nodeAttributes refers to nodes that are not in the result");
	}

	@Test
	public void testReferenceToAnElementThatIsNotInTheResultIsRejected() {
		String metaData = "{\"metaData\":[{\"name\":\"nodes\"},{\"name\":\"edges\"}]}";

		assertRejected(Format.CX1, cx1(metaData, NODES_7_AND_9, "{\"edges\":[{\"@id\":3,\"s\":7,\"t\":8}]}", SUCCESS),
				"The field t of edges refers to nodes that are not in the result");
		assertRejected(Format.CX1, cx1(metaData, NODES_7_AND_9, EDGE_3_FROM_7_TO_9, "{\"edgeAttributes\":[{\"po\":4,\"n\":\"weight\",\"v\":\"1\"}]}", SUCCESS),
				"The field po of edgeAttributes refers to edges that are not in the result");
		assertRejected(Format.CX1, cx1(metaData, NODES_7_AND_9, "{\"nodeCitations\":[{\"po\":[7,8],\"citations\":[1]}]}", "{\"citations\":[{\"@id\":1}]}", SUCCESS),
				"The field po of nodeCitations refers to nodes that are not in the result");
		assertRejected(Format.CX1, cx1(metaData, NODES_7_AND_9, "{\"nodeCitations\":[{\"po\":[7],\"citations\":[1]}]}", SUCCESS),
				"The field citations of nodeCitations refers to citations that are not in the result");
		// A support without the citation it refers to. A query returned this for a node with a support, when no node
		// or edge of the result was linked to that citation.
		assertRejected(Format.CX1, cx1(metaData, NODES_7_AND_9, "{\"nodeSupports\":[{\"po\":[7],\"supports\":[1]}]}",
				"{\"supports\":[{\"@id\":1,\"text\":\"with a citation\",\"citation\":1}]}", SUCCESS),
				"The field citation of supports refers to citations that are not in the result");
		assertRejected(Format.CX1, cx1(metaData, NODES_7_AND_9, "{\"nodeSupports\":[{\"po\":[7],\"supports\":[1]}]}", SUCCESS),
				"The field supports of nodeSupports refers to supports that are not in the result");
		assertRejected(Format.CX1, cx1(metaData, NODES_7_AND_9, "{\"cyVisualProperties\":[{\"properties_of\":\"nodes\",\"applies_to\":8}]}", SUCCESS),
				"cyVisualProperties has properties of one of the nodes that is not in the result");
		assertRejected(Format.CX2, "[{\"CXVersion\":\"2.0\",\"hasFragments\":true},{\"metaData\":[{\"name\":\"nodes\"}]},"
				+ "{\"nodes\":[{\"id\":7}]},{\"edges\":[{\"id\":3,\"s\":7,\"t\":9}]},{\"status\":[{\"success\":true}]}]",
				"The field t of edges refers to nodes that are not in the result");
		assertRejected(Format.CX2, "[{\"CXVersion\":\"2.0\",\"hasFragments\":true},{\"metaData\":[{\"name\":\"nodes\"}]},"
				+ "{\"nodes\":[{\"id\":7}]},{\"nodeBypasses\":[{\"id\":9,\"v\":{}}]},{\"status\":[{\"success\":true}]}]",
				"The field id of nodeBypasses refers to nodes that are not in the result");
	}

	/** The metadata at the end of the document is the one that counts, also when the one at the start is right. */
	@Test
	public void testElementCountThatIsNotTheNumberOfElementsIsRejected() {
		assertRejected(Format.CX1, cx1("{\"metaData\":[{\"name\":\"nodes\"}]}", "{\"nodes\":[]}",
				"{\"metaData\":[{\"name\":\"nodes\",\"elementCount\":1,\"idCounter\":999999}]}", SUCCESS),
				"The element count of nodes in the metadata is not the number of its elements in the result");
		assertRejected(Format.CX1, cx1("{\"metaData\":[{\"name\":\"nodes\",\"elementCount\":2}]}", NODES_7_AND_9,
				"{\"metaData\":[{\"name\":\"nodes\",\"elementCount\":3,\"idCounter\":9}]}", SUCCESS),
				"The element count of nodes in the metadata is not the number of its elements in the result");
	}

	/** What a CX1 interconnect query returned: the id counter of the nodes was the highest id of a query node. */
	@Test
	public void testIdAboveTheIdCounterIsRejected() {
		assertRejected(Format.CX1, cx1("{\"metaData\":[{\"name\":\"nodes\"}]}", NODES_7_AND_9,
				"{\"metaData\":[{\"name\":\"nodes\",\"elementCount\":2,\"idCounter\":7}]}", SUCCESS),
				"The metadata gives the id counter of nodes as 7, and the result has one with the id 9");
	}

	/** A result that ends with an error stopped part of the way, for example with edges and no nodes. */
	@Test
	public void testResultThatEndedWithAnErrorIsNotCheckedForAgreement() throws JsonProcessingException {
		CxResult result = new CxResult(Format.CX1, cx1("{\"metaData\":[{\"name\":\"edges\"}]}", EDGE_3_FROM_7_TO_9,
				"{\"status\":[{\"error\":\"EdgeLimitExceeded\",\"success\":false}]}"));

		assertEquals("EdgeLimitExceeded", result.error());
	}

	/** A CX1 document of these elements, after the number verification. */
	private static String cx1(String... elements) {
		return "[{\"numberVerification\":[{\"longNumber\":281474976710655}]}," + String.join(",", elements) + "]";
	}

	private static void assertRejected(Format format, String document, String reason) {
		AssertionFailedError e = assertThrows(AssertionFailedError.class, () -> new CxResult(format, document));
		assertTrue(e.getMessage().startsWith(reason), () -> "Rejected for another reason: " + e.getMessage());
	}
}
