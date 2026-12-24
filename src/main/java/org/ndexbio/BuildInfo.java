package org.ndexbio;

import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;

/**
 * Which build of the service this is: its version, and the commit and branch it was built from.
 * Maven writes them into build.properties when it builds the jar. The status endpoint reports
 * them, which is how a deployment checks that the build it installed is the one that answers.
 */
final class BuildInfo {

	/**
	 * The value of a property the build did not set. Only the builds made by CI know their
	 * commit and branch, so a jar built on a developer's machine reports this for both.
	 */
	static final String UNKNOWN = "unknown";

	private static final String RESOURCE = "build.properties";

	private static final Properties PROPERTIES = load();

	static final String VERSION = valueOf(PROPERTIES, "version");
	static final String COMMIT = valueOf(PROPERTIES, "commit");
	static final String BRANCH = valueOf(PROPERTIES, "branch");
	static final String TIME = valueOf(PROPERTIES, "time");

	private BuildInfo() {}

	private static Properties load() {
		Properties properties = new Properties();
		try (InputStream in = BuildInfo.class.getResourceAsStream(RESOURCE)) {
			if (in != null)
				properties.load(in);
		} catch (IOException e) {
			// The service runs the same without them. They are reported as unknown.
		}
		return properties;
	}

	/**
	 * @return the value of the property, or {@link #UNKNOWN} if it is missing, empty, or still the
	 *         ${...} placeholder, which is what it is when the classes were not built by Maven.
	 */
	static String valueOf(Properties properties, String key) {
		String value = properties.getProperty(key);
		if (value == null)
			return UNKNOWN;
		value = value.trim();
		if (value.isEmpty() || value.startsWith("${"))
			return UNKNOWN;
		return value;
	}
}
