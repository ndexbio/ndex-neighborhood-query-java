package org.ndexbio.acceptance;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.Locale;

import org.junit.jupiter.api.Test;

/** Checks the labels of queries, which are the file names of the expected results. */
public class QueryTest {

	@Test
	public void testLabels() {
		assertEquals("neighborhood-1step-B.cx2", Query.neighborhood(1, "B").label());
		assertEquals("adjacent-2step-E.cx1", Query.adjacent(2, "E").as(Format.CX1).label());
		assertEquals("direct-A+B-coordinates.cx2", Query.direct("A", "B").keepingCoordinates().label());
		assertEquals("interconnect-A+B-limit4-truncate.cx2", Query.interconnect("A", "B").truncatedAt(4).label());
		assertEquals("interconnect-A+B-limit4-error.cx1", Query.interconnect("A", "B").failingOver(4).as(Format.CX1).label());
	}

	/** In Turkish the lower case of I is a dotless i, which must not get into the file names. */
	@Test
	public void testLabelsDoNotDependOnTheDefaultLocale() {
		Locale original = Locale.getDefault();
		Locale.setDefault(Locale.forLanguageTag("tr-TR"));
		try {
			assertEquals("neighborhood-1step-B.cx2", Query.neighborhood(1, "B").label());
			assertEquals("direct-A+B.cx2", Query.direct("A", "B").label());
			assertEquals("interconnect-A+B.cx1", Query.interconnect("A", "B").as(Format.CX1).label());
		} finally {
			Locale.setDefault(original);
		}
	}
}
