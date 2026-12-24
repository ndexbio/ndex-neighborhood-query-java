package org.ndexbio;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;

import org.junit.jupiter.api.Test;
import org.ndexbio.cxio.aspects.datamodels.NodesElement;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * A query can fail at any point of the document. Wherever that is, {@link Cx1ResultWriter#endWithError(String)}
 * has to leave one JSON document that keeps what was written and ends with a failed status.
 */
public class Cx1ResultWriterTest {

	private static final String ERROR = "it failed";
	private static final String START = "[{\"numberVerification\":[{\"longNumber\":281474976710655}]}";
	private static final String FAILED_STATUS = "{\"status\":[{\"error\":\"it failed\",\"success\":false}]}]";

	private final ByteArrayOutputStream out = new ByteArrayOutputStream();

	@Test
	public void testFailureBeforeTheDocumentIsStarted() throws IOException {
		Cx1ResultWriter writer = new Cx1ResultWriter(out);

		writer.endWithError(ERROR);

		assertEquals(START + "," + FAILED_STATUS, document());
	}

	@Test
	public void testFailureBetweenFragments() throws IOException {
		Cx1ResultWriter writer = new Cx1ResultWriter(out);
		writer.start();
		writeNodes(writer, 1L);

		writer.endWithError(ERROR);

		assertEquals(START + ",{\"nodes\":[{\"@id\":1}]}," + FAILED_STATUS, document());
	}

	@Test
	public void testFailureAfterTheNameOfAFragment() throws IOException {
		Cx1ResultWriter writer = new Cx1ResultWriter(out);
		writer.start();
		writer.startAspectFragment(NodesElement.ASPECT_NAME);

		writer.endWithError(ERROR);

		assertEquals(START + ",{\"nodes\":[]}," + FAILED_STATUS, document());
	}

	@Test
	public void testFailureInAnEmptyFragment() throws IOException {
		Cx1ResultWriter writer = new Cx1ResultWriter(out);
		writer.start();
		writer.startAspectFragment(NodesElement.ASPECT_NAME);
		writer.openFragment();

		writer.endWithError(ERROR);

		assertEquals(START + ",{\"nodes\":[]}," + FAILED_STATUS, document());
	}

	@Test
	public void testFailureBetweenTheElementsOfAFragment() throws IOException {
		Cx1ResultWriter writer = new Cx1ResultWriter(out);
		writer.start();
		writeNodes(writer, 1L);
		writer.startAspectFragment(NodesElement.ASPECT_NAME);
		writer.openFragment();
		writer.writeElement(new NodesElement(2L, null, null));
		writer.writeElement(new NodesElement(3L, null, null));

		writer.endWithError(ERROR);

		assertEquals(START + ",{\"nodes\":[{\"@id\":1}]},{\"nodes\":[{\"@id\":2},{\"@id\":3}]}," + FAILED_STATUS, document());
	}

	@Test
	public void testFailureAfterTheElementsOfAFragment() throws IOException {
		Cx1ResultWriter writer = new Cx1ResultWriter(out);
		writer.start();
		writer.startAspectFragment(NodesElement.ASPECT_NAME);
		writer.openFragment();
		writer.writeElement(new NodesElement(1L, null, null));
		writer.closeFragment();

		writer.endWithError(ERROR);

		assertEquals(START + ",{\"nodes\":[{\"@id\":1}]}," + FAILED_STATUS, document());
	}

	/** A document that has its status, successful or failed, is left as it is. */
	@Test
	public void testNothingIsAddedToADocumentThatHasEnded() throws IOException {
		Cx1ResultWriter succeeded = new Cx1ResultWriter(out);
		succeeded.start();
		succeeded.end();
		succeeded.endWithError(ERROR);
		assertEquals(START + ",{\"status\":[{\"error\":\"\",\"success\":true}]}]", document());

		out.reset();
		Cx1ResultWriter failed = new Cx1ResultWriter(out);
		failed.start();
		failed.end(false, "EdgeLimitExceeded");
		failed.endWithError(ERROR);
		assertEquals(START + ",{\"status\":[{\"error\":\"EdgeLimitExceeded\",\"success\":false}]}]", document());
	}

	private static void writeNodes(Cx1ResultWriter writer, Long... ids) throws IOException {
		writer.startAspectFragment(NodesElement.ASPECT_NAME);
		writer.openFragment();
		for (Long id : ids)
			writer.writeElement(new NodesElement(id, null, null));
		writer.closeFragment();
		writer.endAspectFragment();
	}

	/** What was written, without the line breaks and spaces the writer puts between the elements. */
	private String document() throws IOException {
		String written = out.toString(StandardCharsets.UTF_8);
		JsonNode parsed = new ObjectMapper().reader().with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readTree(written);
		return parsed.toString();
	}
}
