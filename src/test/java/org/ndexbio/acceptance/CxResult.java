package org.ndexbio.acceptance;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;

/**
 * A query result, read from the body of the response.
 *
 * Reading it checks what does not depend on the query: the document is complete JSON, it starts
 * and ends the way its format requires, and in CX2 the attribute declarations come before the
 * aspects that use them. A result that is a success also has to agree with itself: whatever
 * refers to a node or an edge refers to one that is in the result, and the metadata counts the
 * elements that are there. A result that ended with an error is incomplete, and is not checked for that.
 *
 * {@link #canonical()} gives the result in a form that can be compared with a stored one.
 */
final class CxResult {

	/** Reading fails when anything follows the document, which the mapper would otherwise ignore. */
	private static final ObjectMapper MAPPER = new ObjectMapper()
			.enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS)
			.enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

	private static final String META_DATA = "metaData";

	/** The fields that identify an element or the element it belongs to, used to order elements. */
	private static final List<String> ID_FIELDS = List.of("@id", "id", "po", "node", "applies_to");

	/** The aspects whose elements belong to nodes, with the field that holds the ids of those nodes. */
	private static final Map<String, String> NODE_REFERENCES = Map.of("nodeAttributes", "po", "cartesianLayout", "node",
			"functionTerms", "po", "nodeCitations", "po", "nodeSupports", "po", "nodeBypasses", "id");

	/** The aspects whose elements belong to edges, with the field that holds the ids of those edges. */
	private static final Map<String, String> EDGE_REFERENCES = Map.of("edgeAttributes", "po",
			"edgeCitations", "po", "edgeSupports", "po", "edgeBypasses", "id");

	private final Format format;
	private final JsonNode head;
	private final JsonNode last;
	private final List<JsonNode> preMetaData = new ArrayList<>();
	private final List<JsonNode> postMetaData = new ArrayList<>();
	/** The elements of each aspect, from all its fragments, by aspect name. */
	private final Map<String, List<JsonNode>> aspects = new TreeMap<>();

	CxResult(Format format, String body) throws JsonProcessingException {
		this.format = format;
		// A result that was cut short by a failure in the service is not valid JSON and fails here,
		// and so does one with anything after the document.
		JsonNode document = MAPPER.readTree(body);
		assertTrue(document.isArray() && document.size() >= 3, () -> "Not a CX document: " + body);

		head = document.get(0);
		if (format == Format.CX1)
			assertTrue(head.has("numberVerification"), () -> "A CX1 document starts with the number verification, not " + head);
		else
			assertEquals("2.0", head.path("CXVersion").asText(), () -> "A CX2 document starts with its descriptor, not " + head);
		assertTrue(document.get(1).has(META_DATA), () -> "The second element must be the metadata, not " + document.get(1));

		last = document.get(document.size() - 1);
		assertTrue(statusObject().has("success"), () -> "The document must end with a status, not " + last);

		Map<String, Integer> firstFragment = new HashMap<>();
		for (int i = 1; i < document.size() - 1; i++) {
			JsonNode fragment = document.get(i);
			assertTrue(fragment.isObject() && fragment.size() == 1 && fragment.elements().next().isArray(),
					() -> "Not an aspect fragment: " + fragment);
			String aspectName = fragment.fieldNames().next();
			List<JsonNode> elements;
			if (!aspectName.equals(META_DATA))
				elements = aspects.computeIfAbsent(aspectName, name -> new ArrayList<>());
			else
				elements = aspects.isEmpty() ? preMetaData : postMetaData;
			fragment.get(aspectName).forEach(elements::add);
			firstFragment.putIfAbsent(aspectName, i);
		}

		if (format == Format.CX2 && firstFragment.containsKey("attributeDeclarations")) {
			for (String aspectName : List.of("nodes", "edges", "networkAttributes")) {
				assertTrue(firstFragment.getOrDefault(aspectName, Integer.MAX_VALUE) > firstFragment.get("attributeDeclarations"),
						() -> "attributeDeclarations must come before " + aspectName);
			}
		}

		if (isSuccess()) {
			checkReferences();
			checkMetaData();
		}
	}

	/**
	 * Whatever refers to a node, an edge, a citation or a support has to refer to one that is in
	 * the result. A reference to anything else is left over from the network that was queried, or
	 * was made up by the query, and a client that follows it finds nothing.
	 */
	private void checkReferences() {
		Set<Long> nodes = nodeIds();
		Set<Long> edges = edgeIds();
		assertRefersTo(nodes, "nodes", "edges", "s");
		assertRefersTo(nodes, "nodes", "edges", "t");
		NODE_REFERENCES.forEach((aspectName, field) -> assertRefersTo(nodes, "nodes", aspectName, field));
		EDGE_REFERENCES.forEach((aspectName, field) -> assertRefersTo(edges, "edges", aspectName, field));
		for (String links : List.of("nodeCitations", "edgeCitations"))
			assertRefersTo(longs("citations", "@id"), "citations", links, "citations");
		for (String links : List.of("nodeSupports", "edgeSupports"))
			assertRefersTo(longs("supports", "@id"), "supports", links, "supports");
		// A support can do without a citation. Then the field is null, which is not a reference.
		assertRefersTo(longs("citations", "@id"), "citations", "supports", "citation");

		// The visual properties of single nodes and edges in CX1. In CX2 they are the bypasses above.
		for (JsonNode properties : elements("cyVisualProperties")) {
			String of = properties.path("properties_of").asText();
			if (of.equals("nodes") || of.equals("edges")) {
				assertTrue((of.equals("nodes") ? nodes : edges).contains(properties.path("applies_to").asLong()),
						() -> "cyVisualProperties has properties of one of the " + of + " that is not in the result: " + properties);
			}
		}
	}

	private void assertRefersTo(Set<Long> present, String what, String aspectName, String field) {
		Set<Long> absent = longs(aspectName, field);
		absent.removeAll(present);
		assertEquals(Set.of(), absent, () -> "The field " + field + " of " + aspectName + " refers to " + what
				+ " that are not in the result. The result has " + present);
	}

	/**
	 * The metadata has to describe the elements that are in the result: an element count is the
	 * number of elements of the aspect, and no element has an id above the id counter of its
	 * aspect, which is where a client starts when it gives ids to elements it adds. Where an
	 * aspect is in the metadata at both ends of the document, the later entry is the one that counts.
	 */
	private void checkMetaData() {
		Map<String, Long> elementCounts = new TreeMap<>();
		Map<String, Long> idCounters = new TreeMap<>();
		List<JsonNode> entries = new ArrayList<>(preMetaData);
		entries.addAll(postMetaData);
		for (JsonNode entry : entries) {
			String aspectName = entry.path("name").asText();
			if (entry.path("elementCount").isNumber())
				elementCounts.put(aspectName, entry.get("elementCount").asLong());
			if (entry.path("idCounter").isNumber())
				idCounters.put(aspectName, entry.get("idCounter").asLong());
		}

		elementCounts.forEach((aspectName, count) -> assertEquals(elements(aspectName).size(), count.longValue(),
				() -> "The element count of " + aspectName + " in the metadata is not the number of its elements in the result"));
		idCounters.forEach((aspectName, idCounter) -> {
			long highestId = ids(aspectName).stream().mapToLong(Long::longValue).max().orElse(0);
			assertTrue(highestId <= idCounter, () -> "The metadata gives the id counter of " + aspectName + " as " + idCounter
					+ ", and the result has one with the id " + highestId);
		});
	}

	/** The status that ends the document. It is wrapped in a status aspect, except when the CX2 writer reports an error. */
	private JsonNode statusObject() {
		return last.has("status") ? last.get("status").path(0) : last;
	}

	boolean isSuccess() {
		return statusObject().path("success").asBoolean();
	}

	/** The error message of a result that is not a success. */
	String error() {
		return statusObject().path("error").asText();
	}

	/** The elements of an aspect, or an empty list when the result does not have the aspect. */
	List<JsonNode> elements(String aspectName) {
		return aspects.getOrDefault(aspectName, List.of());
	}

	Set<String> aspectNames() {
		return aspects.keySet();
	}

	Set<Long> nodeIds() {
		return ids("nodes");
	}

	Set<Long> edgeIds() {
		return ids("edges");
	}

	/** The ids of the elements of an aspect whose elements have ids. */
	Set<Long> ids(String aspectName) {
		return longs(aspectName, format == Format.CX1 ? "@id" : "id");
	}

	/** The values of a field that holds a number or a list of numbers, over all the elements of an aspect. */
	Set<Long> longs(String aspectName, String field) {
		Set<Long> values = new TreeSet<>();
		for (JsonNode element : elements(aspectName)) {
			JsonNode value = element.path(field);
			if (value.isArray())
				value.forEach(item -> values.add(item.asLong()));
			else if (value.isNumber())
				values.add(value.asLong());
		}
		return values;
	}

	/** The ids of the nodes that the result marks as the nodes that were queried for. */
	Set<Long> queryNodeIds() {
		Set<Long> nodeIds = new TreeSet<>();
		if (format == Format.CX1) {
			for (JsonNode attribute : elements("nodeAttributes")) {
				if (attribute.path("n").asText().equals("querynode") && attribute.path("v").asText().equals("true"))
					nodeIds.add(attribute.get("po").asLong());
			}
		} else {
			for (JsonNode node : elements("nodes")) {
				if (node.path("v").path("querynode").asBoolean())
					nodeIds.add(node.get("id").asLong());
			}
		}
		return nodeIds;
	}

	/** The value of a network attribute as text, or null when the result does not have the attribute. */
	String networkAttribute(String name) {
		if (format == Format.CX1) {
			for (JsonNode attribute : elements("networkAttributes")) {
				if (attribute.path("n").asText().equals(name))
					return attribute.path("v").asText();
			}
			return null;
		}
		JsonNode value = elements("networkAttributes").isEmpty() ? null : elements("networkAttributes").get(0).get(name);
		return value == null ? null : value.asText();
	}

	/**
	 * The result as text that is the same whenever the result means the same.
	 *
	 * The service writes an aspect in several fragments, lists the metadata in the order the
	 * file system lists the aspect files, and writes some elements in the order of a hash table.
	 * None of that order carries meaning in CX, so here the fragments of an aspect are merged,
	 * the aspects are ordered by name, the elements by id and the fields of an object by name.
	 * The order of the values of a list is kept.
	 *
	 * The text is a JSON document with one element per line, so that a difference between two
	 * results shows the elements that differ.
	 */
	String canonical() throws JsonProcessingException {
		StringBuilder text = new StringBuilder("[\n");
		text.append(write(head)).append(",\n");
		appendAspect(text, META_DATA, preMetaData, Comparator.comparing((JsonNode element) -> element.path("name").asText()));
		for (Map.Entry<String, List<JsonNode>> aspect : aspects.entrySet()) {
			appendAspect(text, aspect.getKey(), aspect.getValue(), Comparator.comparingLong(CxResult::idOf));
		}
		if (!postMetaData.isEmpty())
			appendAspect(text, META_DATA, postMetaData, Comparator.comparing((JsonNode element) -> element.path("name").asText()));
		text.append(write(last)).append("\n]\n");
		return text.toString();
	}

	private static void appendAspect(StringBuilder text, String aspectName, List<JsonNode> elements, Comparator<JsonNode> order)
			throws JsonProcessingException {
		List<JsonNode> sorted = new ArrayList<>(elements);
		sorted.sort(order.thenComparing(CxResult::writeUnchecked));
		List<String> lines = new ArrayList<>();
		for (JsonNode element : sorted)
			lines.add(" " + write(element));
		text.append("{").append(MAPPER.writeValueAsString(aspectName)).append(":[");
		if (!lines.isEmpty())
			text.append("\n").append(String.join(",\n", lines)).append("\n");
		text.append("]},\n");
	}

	/** The id of an element or of the element it belongs to, or the largest number when it has neither. */
	private static long idOf(JsonNode element) {
		for (String field : ID_FIELDS) {
			JsonNode value = element.path(field);
			if (value.isArray() && value.size() > 0)
				value = value.get(0);
			if (value.isNumber())
				return value.asLong();
		}
		return Long.MAX_VALUE;
	}

	/** Writes a value on one line, with the fields of every object ordered by name. */
	private static String write(JsonNode value) throws JsonProcessingException {
		return MAPPER.writeValueAsString(MAPPER.treeToValue(value, Object.class));
	}

	private static String writeUnchecked(JsonNode value) {
		try {
			return write(value);
		} catch (JsonProcessingException e) {
			throw new IllegalStateException(e);
		}
	}
}
