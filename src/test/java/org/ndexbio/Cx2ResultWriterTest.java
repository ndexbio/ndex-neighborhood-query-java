package org.ndexbio;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.ndexbio.cx2.aspect.element.core.CxMetadata;
import org.ndexbio.cx2.aspect.element.core.CxNode;
import org.ndexbio.model.exceptions.NdexException;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * A query can fail at any point of the document. Wherever that is, {@link Cx2ResultWriter#endWithError(String)}
 * has to leave one JSON document that keeps what was written and ends with the error element of CX2.
 */
public class Cx2ResultWriterTest {

	private static final String ERROR = "it failed";
	private static final String START = "[{\"CXVersion\":\"2.0\",\"hasFragments\":true}";
	private static final String METADATA = "{\"metaData\":[{\"name\":\"nodes\"}]}";
	private static final String FAILED_STATUS = "{\"error\":\"it failed\",\"success\":false}]";

	private final ByteArrayOutputStream out = new ByteArrayOutputStream();

	@Test
	public void testFailureBeforeTheDocumentIsStarted() throws IOException, NdexException {
		Cx2ResultWriter writer = new Cx2ResultWriter(out);

		writer.endWithError(ERROR);

		assertEquals(START + ",{\"metaData\":[]}," + FAILED_STATUS, document());
	}

	@Test
	public void testFailureAfterTheMetadata() throws IOException, NdexException {
		Cx2ResultWriter writer = new Cx2ResultWriter(out);
		writer.writeMetadata(List.of(new CxMetadata(CxNode.ASPECT_NAME)));

		writer.endWithError(ERROR);

		assertEquals(START + "," + METADATA + "," + FAILED_STATUS, document());
	}

	@Test
	public void testFailureBetweenFragments() throws IOException, NdexException {
		Cx2ResultWriter writer = new Cx2ResultWriter(out);
		writer.writeMetadata(List.of(new CxMetadata(CxNode.ASPECT_NAME)));
		writer.startAspectFragment(CxNode.ASPECT_NAME);
		writer.writeElementInFragment(new CxNode(1L));
		writer.endAspectFragment();

		writer.endWithError(ERROR);

		assertEquals(START + "," + METADATA + ",{\"nodes\":[{\"id\":1}]}," + FAILED_STATUS, document());
	}

	@Test
	public void testFailureInAnEmptyFragment() throws IOException, NdexException {
		Cx2ResultWriter writer = new Cx2ResultWriter(out);
		writer.writeMetadata(List.of(new CxMetadata(CxNode.ASPECT_NAME)));
		writer.startAspectFragment(CxNode.ASPECT_NAME);

		writer.endWithError(ERROR);

		assertEquals(START + "," + METADATA + ",{\"nodes\":[]}," + FAILED_STATUS, document());
	}

	@Test
	public void testFailureBetweenTheElementsOfAFragment() throws IOException, NdexException {
		Cx2ResultWriter writer = new Cx2ResultWriter(out);
		writer.writeMetadata(List.of(new CxMetadata(CxNode.ASPECT_NAME)));
		writer.startAspectFragment(CxNode.ASPECT_NAME);
		writer.writeElementInFragment(new CxNode(1L));
		writer.writeElementInFragment(new CxNode(2L));

		writer.endWithError(ERROR);

		assertEquals(START + "," + METADATA + ",{\"nodes\":[{\"id\":1},{\"id\":2}]}," + FAILED_STATUS, document());
	}

	/** The first call of the CXWriter, whichever it is, starts the document. */
	@Test
	public void testFailureInADocumentThatStartsWithAFragment() throws IOException, NdexException {
		Cx2ResultWriter writer = new Cx2ResultWriter(out);
		writer.startAspectFragment(CxNode.ASPECT_NAME);
		writer.writeElementInFragment(new CxNode(1L));

		writer.endWithError(ERROR);

		assertEquals(START + ",{\"nodes\":[{\"id\":1}]}," + FAILED_STATUS, document());
	}

	/** A document that has its status, successful or failed, is left as it is. */
	@Test
	public void testNothingIsAddedToADocumentThatHasEnded() throws IOException, NdexException {
		Cx2ResultWriter succeeded = new Cx2ResultWriter(out);
		succeeded.writeMetadata(List.of(new CxMetadata(CxNode.ASPECT_NAME)));
		succeeded.finish();
		succeeded.endWithError(ERROR);
		assertEquals(START + "," + METADATA + ",{\"status\":[{\"success\":true}]}]", document());

		out.reset();
		Cx2ResultWriter failed = new Cx2ResultWriter(out);
		failed.writeMetadata(List.of(new CxMetadata(CxNode.ASPECT_NAME)));
		failed.printError("EdgeLimitExceeded");
		failed.endWithError(ERROR);
		assertEquals(START + "," + METADATA + ",{\"error\":\"EdgeLimitExceeded\",\"success\":false}]", document());
	}

	/** What was written, without the line breaks between the elements and with the fields of an object in alphabetical order. */
	private String document() throws IOException {
		String written = out.toString(StandardCharsets.UTF_8);
		ObjectMapper mapper = new ObjectMapper();
		JsonNode parsed = mapper.reader().with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readTree(written);
		return mapper.writer().with(com.fasterxml.jackson.databind.SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS)
				.writeValueAsString(mapper.treeToValue(parsed, Object.class));
	}
}
