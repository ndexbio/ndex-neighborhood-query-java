package org.ndexbio;

import java.io.IOException;
import java.io.OutputStream;
import java.util.List;

import org.ndexbio.cx2.aspect.element.core.CxAspectElement;
import org.ndexbio.cx2.aspect.element.core.CxMetadata;
import org.ndexbio.cx2.io.CXWriter;
import org.ndexbio.model.exceptions.NdexException;

import com.fasterxml.jackson.core.JsonGenerationException;
import com.fasterxml.jackson.databind.JsonMappingException;

/**
 * Writes the CX2 result of a query and keeps track of how far the document has got, so
 * that a query which fails part of the way can still end the document with a failed status.
 * {@link CXWriter} knows its state but does not show it.
 */
class Cx2ResultWriter extends CXWriter {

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

	@Override
	public void writeAspectFromAspectFile(String aspectName, String aspectElementArrayFilePath)
			throws NdexException, IOException {
		started = true;
		super.writeAspectFromAspectFile(aspectName, aspectElementArrayFilePath);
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
