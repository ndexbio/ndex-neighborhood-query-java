package org.ndexbio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Properties;

import org.junit.jupiter.api.Test;

public class BuildInfoTest {

	/**
	 * Fails if Maven stops filling in build.properties, for example when the resource filtering
	 * in pom.xml is changed. A deployment has to refuse a jar that does not say what it was built from.
	 */
	@Test
	public void testMavenFillsInTheVersionAndTheBuildTime() {
		assertNotEquals(BuildInfo.UNKNOWN, BuildInfo.VERSION);
		assertTrue(BuildInfo.TIME.matches("\\d{4}-\\d{2}-\\d{2}T\\d{2}:\\d{2}:\\d{2}Z"), BuildInfo.TIME);
	}

	/** The commit and the branch are passed by CI. Any other build must not look like a CI build. */
	@Test
	public void testCommitIsUnknownOrAFullSha() {
		assertTrue(BuildInfo.COMMIT.equals(BuildInfo.UNKNOWN) || BuildInfo.COMMIT.matches("[0-9a-f]{40}"),
				BuildInfo.COMMIT);
	}

	@Test
	public void testValueOf() {
		Properties properties = new Properties();
		properties.setProperty("set", " 1.2.0 ");
		properties.setProperty("empty", "");
		properties.setProperty("placeholder", "${build.commit}");

		assertEquals("1.2.0", BuildInfo.valueOf(properties, "set"));
		assertEquals(BuildInfo.UNKNOWN, BuildInfo.valueOf(properties, "empty"));
		assertEquals(BuildInfo.UNKNOWN, BuildInfo.valueOf(properties, "placeholder"));
		assertEquals(BuildInfo.UNKNOWN, BuildInfo.valueOf(properties, "missing"));
	}
}
