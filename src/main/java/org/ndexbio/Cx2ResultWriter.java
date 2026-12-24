package org.ndexbio;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.List;

import org.ndexbio.cx2.aspect.element.core.CxAspectElement;
import org.ndexbio.cx2.aspect.element.core.CxMetadata;
import org.ndexbio.cx2.io.CXWriter;
import org.ndexbio.model.exceptions.NdexException;

import com.fasterxml.jackson.core.JsonGenerationException;
import com.fasterxml.jackson.core.JsonParseException;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectReader;

/**
 * Writes the CX2 result of a query and keeps track of how far the document has got, so
 * that a query which fails part of the way can still end the document with a failed status.
 * {@link CXWriter} knows its state but does not show it.
 */
class Cx2ResultWriter extends CXWriter {

	/** Reads a file that has to be one JSON value and nothing after it. */
	private static final ObjectReader JSON_READER = new ObjectMapper().reader().with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
	private static final String BYTE_ORDER_MARK = "\uFEFF";

	// The CXWriter writes the start of the document in the first of these calls.
	private boolean started = false;
	private boolean inFragment = false;
	private boolean ended = false;

	Cx2ResultWriter(OutputStream out) {
		super(out, true);
	}

	@Override
	public void writeMetadata(List<CxMetadata> metadata) throws NdexException, IOException {
		started = true;
		super.writeMetadata(metadata);
	}

	@Override
	public void writeFullAspectFragment(List<? extends CxAspectElement<?>> fragment)
			throws JsonGenerationException, JsonMappingException, IOException, NdexException {
		started = true;
		super.writeFullAspectFragment(fragment);
	}

	/**
	 * Writes an aspect as it is stored. The CXWriter copies the file into the document without 
	 * looking at it, after it has written the name of the aspect. A file that is cut short or 
	 * can't be read would leave a document that is not JSON, and that no status can repair. So 
	 * here the file is read and checked first, and nothing is written when it is not a JSON list. 
	 * The file is held in memory, which is fine for the small aspects that are copied this way.
	 * <p>
	 * The text that is checked is the text that is written. The file is decoded once, as UTF-8 
	 * and nothing else, because that is what the document is. A JSON parser that is given the 
	 * bytes also accepts UTF-16 and UTF-32, and skips a byte order mark, none of which can be 
	 * copied into the middle of a UTF-8 document. A byte order mark at the start is left out.
	 * 
	 * @throws IOException if the file can't be read, or is not one JSON list in UTF-8 and nothing else.
	 */
	@Override
	public void writeAspectFromAspectFile(String aspectName, String aspectElementArrayFilePath)
			throws NdexException, IOException {
		String content = readUtf8(aspectName, Files.readAllBytes(Paths.get(aspectElementArrayFilePath)));
		if (content.startsWith(BYTE_ORDER_MARK))
			content = content.substring(BYTE_ORDER_MARK.length());
		JsonNode elements = JSON_READER.readTree(content);
		if (elements == null || !elements.isArray())
			throw new JsonParseException((JsonParser) null, "The file of the aspect " + aspectName + " is not a JSON list.");
		writeAspectFromJSONString(aspectName, content);
	}

	/** Decodes bytes that have to be UTF-8. A sequence that is not, is an error and not replaced. */
	private static String readUtf8(String aspectName, byte[] bytes) throws JsonParseException {
		try {
			return StandardCharsets.UTF_8.newDecoder()
					.onMalformedInput(CodingErrorAction.REPORT)
					.onUnmappableCharacter(CodingErrorAction.REPORT)
					.decode(ByteBuffer.wrap(bytes)).toString();
		} catch (CharacterCodingException e) {
			throw new JsonParseException((JsonParser) null, "The file of the aspect " + aspectName + " is not UTF-8.", e);
		}
	}

	@Override
	public void writeAspectFromJSONString(String aspectName, String JSONString) throws NdexException, IOException {
		started = true;
		super.writeAspectFromJSONString(aspectName, JSONString);
	}

	@Override
	public void startAspectFragment(String aspectName) throws IOException, NdexException {
		started = true;
		super.startAspectFragment(aspectName);
		inFragment = true;
	}

	@Override
	public void endAspectFragment() throws NdexException, IOException {
		super.endAspectFragment();
		inFragment = false;
	}

	@Override
	public void finish() throws IOException, NdexException {
		super.finish();
		ended = true;
	}

	@Override
	public void printError(String errorMsg)
			throws JsonGenerationException, JsonMappingException, IOException, NdexException {
		super.printError(errorMsg);
		ended = true;
	}

	/**
	 * Closes what is open in the document and ends it with the error element that
	 * {@link #printError(String)} writes. The elements written so far stay in the document.
	 * Does nothing if the document has already ended.
	 *
	 * @param message the error of the last element.
	 * @throws IOException if the output can't be written to.
	 * @throws NdexException if the CXWriter is in a state that this class did not track.
	 */
	void endWithError(String message) throws IOException, NdexException {
		if (ended)
			return;
		if (!started)
			writeMetadata(List.of());
		if (inFragment)
			endAspectFragment();
		printError(message);
	}
}
