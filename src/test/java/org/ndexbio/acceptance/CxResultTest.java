package org.ndexbio.acceptance;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.core.JsonProcessingException;

/** Checks that {@link CxResult} rejects a response body that is not exactly one CX document. */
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
}
