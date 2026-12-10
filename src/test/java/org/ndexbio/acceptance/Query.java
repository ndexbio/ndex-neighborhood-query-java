package org.ndexbio.acceptance;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

import org.ndexbio.model.object.SimplePathQuery;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * A query as a client sends it. The four types are the ones the NDEx web application offers;
 * the service has two endpoints and tells the types apart by the search depth and directOnly.
 *
 * @param nodes the names of the query nodes in the {@link SampleNetwork} that is queried.
 * @param edgeLimit the most edges the result may have, or 0 for no limit.
 */
record Query(Type type, int depth, List<String> nodes, int edgeLimit, boolean errorWhenLimitIsOver,
		Format format, boolean preserveCoordinates) {

	enum Type {
		NEIGHBORHOOD, ADJACENT, DIRECT, INTERCONNECT
	}

	private static final ObjectMapper MAPPER = new ObjectMapper();

	static Query neighborhood(int depth, String... nodes) {
		return new Query(Type.NEIGHBORHOOD, depth, List.of(nodes), 0, false, Format.CX2, false);
	}

	static Query adjacent(int depth, String... nodes) {
		return new Query(Type.ADJACENT, depth, List.of(nodes), 0, false, Format.CX2, false);
	}

	/** The interconnect endpoint with a depth of 1. */
	static Query direct(String... nodes) {
		return new Query(Type.DIRECT, 1, List.of(nodes), 0, false, Format.CX2, false);
	}

	/** The interconnect endpoint with a depth of 2. */
	static Query interconnect(String... nodes) {
		return new Query(Type.INTERCONNECT, 2, List.of(nodes), 0, false, Format.CX2, false);
	}

	Query as(Format newFormat) {
		return new Query(type, depth, nodes, edgeLimit, errorWhenLimitIsOver, newFormat, preserveCoordinates);
	}

	/** The result is cut at the limit and marked with EdgeLimitExceeded. */
	Query truncatedAt(int limit) {
		return new Query(type, depth, nodes, limit, false, format, preserveCoordinates);
	}

	/** The result is an error when it has more edges than the limit. */
	Query failingOver(int limit) {
		return new Query(type, depth, nodes, limit, true, format, preserveCoordinates);
	}

	/** Only CX2 results can keep the coordinates of the nodes. */
	Query keepingCoordinates() {
		return new Query(type, depth, nodes, edgeLimit, errorWhenLimitIsOver, format, true);
	}

	/** The path and query string of the request, after /query/v1. */
	String path(SampleNetwork network) {
		String endpoint = type == Type.NEIGHBORHOOD || type == Type.ADJACENT ? "query" : "interconnectquery";
		List<String> parameters = new ArrayList<>();
		if (format == Format.CX2)
			parameters.add("outputCX2=true");
		if (preserveCoordinates)
			parameters.add("preserveCoordinates=true");
		return "/network/" + network.uuid() + "/" + endpoint
				+ (parameters.isEmpty() ? "" : "?" + String.join("&", parameters));
	}

	/**
	 * The request body, serialized from the same object as the NDEx server sends. The search
	 * string is sent with the node ids, as the NDEx server does; the service only copies it
	 * into the prov:wasGeneratedBy attribute of the result.
	 */
	String body(SampleNetwork network) throws JsonProcessingException {
		SimplePathQuery query = new SimplePathQuery();
		query.setSearchString(String.join(" ", nodes));
		query.setNodeIds(nodes.stream().map(network::nodeId).toList());
		query.setSearchDepth(depth);
		query.setDirectOnly(type == Type.ADJACENT);
		query.setEdgeLimit(edgeLimit);
		query.setErrorWhenLimitIsOver(errorWhenLimitIsOver);
		return MAPPER.writeValueAsString(query);
	}

	/** Names the query in test reports and in the file name of its expected result. */
	String label() {
		// Not in the default locale: in Turkish the lower case of I is not i, and the label is a file name.
		StringBuilder label = new StringBuilder(type.name().toLowerCase(Locale.ROOT));
		if (type == Type.NEIGHBORHOOD || type == Type.ADJACENT)
			label.append('-').append(depth).append("step");
		label.append('-').append(String.join("+", nodes));
		if (edgeLimit > 0)
			label.append("-limit").append(edgeLimit).append(errorWhenLimitIsOver ? "-error" : "-truncate");
		if (preserveCoordinates)
			label.append("-coordinates");
		return label.append('.').append(format.extension()).toString();
	}
}
