package org.ndexbio.acceptance;

import java.util.Locale;

/** The format a query result is asked for. */
enum Format {
	CX1, CX2;

	/** The part of the name of an expected result file that tells the format. */
	String extension() {
		return name().toLowerCase(Locale.ROOT);
	}
}
