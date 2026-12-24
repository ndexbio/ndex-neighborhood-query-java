package org.ndexbio.acceptance;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;

/**
 * The networks in src/test/resources that the acceptance and regression tests query.
 * src/test/resources/acceptance/README.md describes each of them.
 */
enum SampleNetwork {

	/** The example of the "Network Query Modes" help of the NDEx web application, as an NDEx server stored it. */
	QUERY_MODES("query-modes", "5d186918-4dfd-11ef-a7fd-005056ae23aa", true, "A:165 B:157 C:163 D:161 E:155 F:159"),

	/** Self loops, parallel edges, an isolated node, a second component and nodes 1, 2 and 3 steps from Q1. */
	TRAVERSAL("traversal", "2f3cc7a5-748c-43b3-86f0-1935f95a1d22", true,
			"Q1:1 Q2:2 L:3 S:4 T:5 U:6 V:7 M:8 N:9 ISO:10 X:11 Y:12"),

	/** Attributes of every data type, citations, supports, function terms and visual properties of single nodes and edges. */
	ANNOTATED("annotated", "2bed276f-fa40-4111-ba05-39164beaa0c8", true, "Alpha:1 Beta:2 Gamma:3 Delta:4"),

	/** Two nodes and no edges aspect. */
	NODES_ONLY("nodes-only", "d3442940-609f-456e-b09e-4a3ba2cd60d5", true, "Solo1:1 Solo2:2"),

	/** QUERY_MODES with querynode and querynode(1) node attributes left by earlier queries. */
	QUERYNODE_ATTRIBUTES("querynode-attributes", "bfd99378-850a-4709-b432-f47c99b3c44d", false, QUERY_MODES.nodes),

	/** QUERY_MODES with supports linked to B, A and D. */
	NODE_SUPPORTS("node-supports", "103790ba-e883-47b0-a980-d7e18271dc2a", false, QUERY_MODES.nodes),

	/** QUERY_MODES without node attributes: attributeDeclarations has no nodes entry. */
	NO_NODE_DECLARATIONS("no-node-declarations", "e26de1e2-687e-46dc-b97d-761dae861dff", false, QUERY_MODES.nodes),

	/** QUERY_MODES without any attribute: there is no attributeDeclarations aspect. */
	NO_DECLARATIONS("no-declarations", "37ce09a2-5339-4aa8-9bb6-e6e762388b3c", false, QUERY_MODES.nodes);

	/**
	 * The name of a query node that no sample network has, for queries on a node id that is not in
	 * the network. The service is given such an id when its caller holds ids of another network or
	 * of an earlier version of this one. It stands for {@link #UNKNOWN_NODE_ID} in every network.
	 */
	static final String UNKNOWN_NODE = "unknown";

	/** Higher than the id of every node and every edge of the sample networks. */
	static final long UNKNOWN_NODE_ID = 999_999L;

	private final String label;
	private final String uuid;
	private final boolean hasCx1;
	private final Map<String, Long> nodes;

	SampleNetwork(String label, String uuid, boolean hasCx1, String nodes) {
		this(label, uuid, hasCx1, parse(nodes));
	}

	SampleNetwork(String label, String uuid, boolean hasCx1, Map<String, Long> nodes) {
		this.label = label;
		this.uuid = uuid;
		this.hasCx1 = hasCx1;
		this.nodes = nodes;
	}

	private static Map<String, Long> parse(String nodes) {
		Map<String, Long> result = new LinkedHashMap<>();
		for (String node : nodes.split(" ")) {
			String[] nameAndId = node.split(":");
			result.put(nameAndId[0], Long.valueOf(nameAndId[1]));
		}
		return result;
	}

	/** A readable name, which is also the directory of the expected results of this network. */
	String label() {
		return label;
	}

	/** The id of the network, which is the name of its directory in src/test/resources. */
	String uuid() {
		return uuid;
	}

	/** The formats the network is stored in. Every network is stored in CX2. */
	List<Format> formats() {
		return hasCx1 ? List.of(Format.CX1, Format.CX2) : List.of(Format.CX2);
	}

	/** The id of a node of this network, or {@link #UNKNOWN_NODE_ID} for {@link #UNKNOWN_NODE}. */
	long nodeId(String nodeName) {
		if (nodeName.equals(UNKNOWN_NODE))
			return UNKNOWN_NODE_ID;
		Long id = nodes.get(nodeName);
		if (id == null)
			throw new NoSuchElementException("Network " + label + " has no node " + nodeName);
		return id;
	}

	String nodeName(long nodeId) {
		for (Map.Entry<String, Long> node : nodes.entrySet()) {
			if (node.getValue() == nodeId)
				return node.getKey();
		}
		throw new NoSuchElementException("Network " + label + " has no node with id " + nodeId);
	}
}
