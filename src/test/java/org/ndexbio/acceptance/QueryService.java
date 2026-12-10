package org.ndexbio.acceptance;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;

import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.ndexbio.App;
import org.ndexbio.NetworkQueryManager;
import org.ndexbio.NetworkQueryManagerTest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import ch.qos.logback.classic.Level;

/**
 * The query service as it is deployed, on a free port, serving the networks in src/test/resources.
 * The tests send it the same HTTP requests as the NDEx server does. Queries are made with node
 * ids, so Solr is never asked.
 */
final class QueryService implements AutoCloseable {

	/** Where the networks are. Each one is a directory named by the id of the network. */
	static final Path NETWORKS = Paths.get("src", "test", "resources");

	private static final HttpClient HTTP = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();

	private final Server server;
	private final String baseUri;
	private final Level originalLogLevel;

	private QueryService(Server server, Level originalLogLevel) {
		this.server = server;
		this.baseUri = "http://localhost:" + ((ServerConnector) server.getConnectors()[0]).getLocalPort() + "/query/v1";
		this.originalLogLevel = originalLogLevel;
	}

	static QueryService start() throws Exception {
		// Without a logback configuration everything is logged at DEBUG, which for Jetty is megabytes
		// per run. The service sets the same level when it starts.
		ch.qos.logback.classic.Logger rootLog = (ch.qos.logback.classic.Logger) LoggerFactory.getLogger(Logger.ROOT_LOGGER_NAME);
		Level originalLogLevel = rootLog.getLevel();
		rootLog.setLevel(Level.INFO);

		NetworkQueryManager.setDataFilePathPrefix(NETWORKS.toAbsolutePath() + File.separator);
		Server server = App.createServer(0);
		server.start();
		return new QueryService(server, originalLogLevel);
	}

	/** Sends the query and returns the result, which must be a 200 with a complete CX document. */
	CxResult run(SampleNetwork network, Query query) throws Exception {
		HttpRequest request = HttpRequest.newBuilder(URI.create(baseUri + query.path(network)))
				.timeout(Duration.ofSeconds(30))
				.header("Content-Type", "application/json")
				.POST(HttpRequest.BodyPublishers.ofString(query.body(network))).build();
		HttpResponse<String> response = HTTP.send(request, HttpResponse.BodyHandlers.ofString());

		assertEquals(200, response.statusCode(), () -> request.uri() + " answered " + response.body());
		String contentType = response.headers().firstValue("Content-Type").orElse("");
		assertTrue(contentType.startsWith("application/json"), () -> request.uri() + " answered with Content-Type " + contentType);
		return new CxResult(query.format(), response.body());
	}

	@Override
	public void close() throws Exception {
		server.stop();
		NetworkQueryManager.setDataFilePathPrefix(NetworkQueryManagerTest.ORIG_PATH_PREFIX);
		((ch.qos.logback.classic.Logger) LoggerFactory.getLogger(Logger.ROOT_LOGGER_NAME)).setLevel(originalLogLevel);
	}
}
