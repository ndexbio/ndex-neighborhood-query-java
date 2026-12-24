package org.ndexbio;

import java.io.IOException;
import java.io.OutputStream;

import org.ndexbio.cxio.core.NdexCXNetworkWriter;

import com.fasterxml.jackson.core.JsonProcessingException;

/**
 * Writes the CX1 result of a query and keeps track of how far the document has got, so
 * that a query which fails part of the way can still end the document with a failed status.
 */
class Cx1ResultWriter extends NdexCXNetworkWriter {

	private enum Position { NOT_STARTED, BETWEEN_FRAGMENTS, FRAGMENT_NAMED, FRAGMENT_OPEN, FRAGMENT_CLOSED, ENDED }

	private Position position = Position.NOT_STARTED;

	Cx1ResultWriter(OutputStream out) throws IOException {
		super(out, true);
	}

	@Override
	public void start() throws IOException {
		super.start();
		position = Position.BETWEEN_FRAGMENTS;
	}

	@Override
	public void startAspectFragment(String aspectName) throws IOException {
		super.startAspectFragment(aspectName);
		position = Position.FRAGMENT_NAMED;
	}

	@Override
	public void openFragment() throws IOException {
		super.openFragment();
		position = Position.FRAGMENT_OPEN;
	}

	@Override
	public void closeFragment() throws IOException {
		super.closeFragment();
		position = Position.FRAGMENT_CLOSED;
	}

	@Override
	public void endAspectFragment() throws IOException {
		super.endAspectFragment();
		position = Position.BETWEEN_FRAGMENTS;
	}

	@Override
	public void end() throws JsonProcessingException, IOException {
		super.end();
		position = Position.ENDED;
	}

	@Override
	public void end(boolean isSuccess, String message) throws JsonProcessingException, IOException {
		super.end(isSuccess, message);
		position = Position.ENDED;
	}

	/**
	 * Closes what is open in the document and ends it with a failed status. The elements
	 * written so far stay in the document. Does nothing if the document has already ended.
	 *
	 * @param message the error of the status element.
	 * @throws IOException if the output can't be written to.
	 */
	void endWithError(String message) throws IOException {
		if (position == Position.ENDED)
			return;
		if (position == Position.NOT_STARTED)
			start();
		if (position == Position.FRAGMENT_NAMED)
			openFragment();
		if (position == Position.FRAGMENT_OPEN)
			closeFragment();
		if (position == Position.FRAGMENT_CLOSED)
			endAspectFragment();
		end(false, message);
	}
}
