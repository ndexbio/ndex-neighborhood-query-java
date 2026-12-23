package org.ndexbio;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.ndexbio.cx2.aspect.element.core.CxMetadata;
import org.ndexbio.cx2.aspect.element.core.CxNode;
import org.ndexbio.model.exceptions.NdexException;

import com.fasterxml.jackson.core.JsonProcessingException;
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

	@TempDir
	Path dir;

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

	// ---------------------------------------------------------------- aspects that are copied from a file

	/** A file that is one JSON list goes into the document as it is, with its spaces and line breaks. */
	@Test
	public void testAspectFileIsCopiedAsItIs() throws IOException, NdexException {
		String stored = "[ {\"widget\": \"degree\",\n   \"limit\": 1.50} ]\n";
		Path file = Files.writeString(dir.resolve("filterWidgets"), stored);
		Cx2ResultWriter writer = new Cx2ResultWriter(out);
		writer.writeMetadata(List.of(new CxMetadata(CxNode.ASPECT_NAME)));

		writer.writeAspectFromAspectFile("filterWidgets", file.toString());
		writer.finish();

		assertTrue(out.toString(StandardCharsets.UTF_8).contains("{\"filterWidgets\":" + stored + "},"), () -> out.toString(StandardCharsets.UTF_8));
		assertEquals(START + "," + METADATA + ",{\"filterWidgets\":[{\"limit\":1.5,\"widget\":\"degree\"}]},{\"status\":[{\"success\":true}]}]", document());
	}

	/** Files that are not one JSON list and nothing else: cut short, another kind of value, empty, with something after the list, not JSON. */
	static Stream<String> damagedAspectFiles() {
		return Stream.of("[{\"widget\":\"degree\",\"on\":", "[{\"widget\":\"degree\"}", "{\"widget\":\"degree\"}", "\"degree\"", "12", "null",
				"", "  \n", "[] []", "[]]", "[],", "not JSON");
	}

	/**
	 * The CXWriter copies a file into the document after it has written the name of the aspect, so a damaged file
	 * left a document that no status could make valid. Nothing of a damaged file is written now, and the document
	 * can be ended.
	 */
	@ParameterizedTest
	@MethodSource("damagedAspectFiles")
	public void testDamagedAspectFileIsNotWritten(String stored) throws IOException, NdexException {
		Path file = Files.writeString(dir.resolve("filterWidgets"), stored);
		Cx2ResultWriter writer = new Cx2ResultWriter(out);
		writer.writeMetadata(List.of(new CxMetadata(CxNode.ASPECT_NAME)));
		byte[] writtenBefore = out.toByteArray();

		assertThrows(JsonProcessingException.class, () -> writer.writeAspectFromAspectFile("filterWidgets", file.toString()));

		assertArrayEquals(writtenBefore, out.toByteArray());
		writer.endWithError(ERROR);
		assertEquals(START + "," + METADATA + "," + FAILED_STATUS, document());
	}

	@Test
	public void testAspectFileThatIsNotThereIsNotWritten() throws IOException, NdexException {
		Cx2ResultWriter writer = new Cx2ResultWriter(out);
		writer.writeMetadata(List.of(new CxMetadata(CxNode.ASPECT_NAME)));
		byte[] writtenBefore = out.toByteArray();

		assertThrows(NoSuchFileException.class, () -> writer.writeAspectFromAspectFile("filterWidgets", dir.resolve("filterWidgets").toString()));

		assertArrayEquals(writtenBefore, out.toByteArray());
		writer.endWithError(ERROR);
		assertEquals(START + "," + METADATA + "," + FAILED_STATUS, document());
	}

	/** An aspect file can be the first thing in the document. A damaged one leaves a document that was not started. */
	@Test
	public void testAspectFileAsTheFirstThingInTheDocument() throws IOException, NdexException {
		Path file = Files.writeString(dir.resolve("filterWidgets"), "[{\"widget\":\"degree\"}]");
		Cx2ResultWriter writer = new Cx2ResultWriter(out);
		writer.writeAspectFromAspectFile("filterWidgets", file.toString());
		writer.endWithError(ERROR);
		assertEquals(START + ",{\"filterWidgets\":[{\"widget\":\"degree\"}]}," + FAILED_STATUS, document());

		out.reset();
		Files.writeString(file, "[{\"widget\":");
		Cx2ResultWriter failed = new Cx2ResultWriter(out);
		assertThrows(JsonProcessingException.class, () -> failed.writeAspectFromAspectFile("filterWidgets", file.toString()));
		assertEquals(0, out.size());
		failed.endWithError(ERROR);
		assertEquals(START + ",{\"metaData\":[]}," + FAILED_STATUS, document());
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
