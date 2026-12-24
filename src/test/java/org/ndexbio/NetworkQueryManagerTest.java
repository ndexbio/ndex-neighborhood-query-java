package org.ndexbio;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.AccessDeniedException;
import java.nio.file.NoSuchFileException;
import java.time.Duration;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Stream;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.ndexbio.cx2.aspect.element.core.Cx2Network;
import org.ndexbio.cx2.aspect.element.core.CxEdge;
import org.ndexbio.cx2.aspect.element.core.CxNode;
import org.ndexbio.cx2.aspect.element.core.CxOpaqueAspectElement;
import org.ndexbio.cxio.aspects.datamodels.EdgesElement;
import org.ndexbio.cxio.aspects.datamodels.NetworkAttributesElement;
import org.ndexbio.cxio.aspects.datamodels.NodesElement;
import org.ndexbio.cxio.core.readers.NiceCXNetworkReader;
import org.ndexbio.model.cx.NiceCXNetwork;
import org.ndexbio.model.cx.NodeSupportLinksElement;
import org.ndexbio.model.cx.SupportElement;
import org.ndexbio.model.exceptions.NdexException;
import org.ndexbio.model.object.SimplePathQuery;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonParseException;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.RuntimeJsonMappingException;
import com.fasterxml.jackson.databind.exc.MismatchedInputException;

/**
 *
 * @author churas
 */
public class NetworkQueryManagerTest {
	
	public static String ORIG_PATH_PREFIX = "/opt/ndex/data/";
	public static UUID NETWORK_ID = UUID.fromString("5d186918-4dfd-11ef-a7fd-005056ae23aa");
	/** Same nodes and edges as NETWORK_ID, plus nodeSupports and supports aspects (CX2 only). */
	public static UUID NODE_SUPPORTS_NETWORK_ID = UUID.fromString("103790ba-e883-47b0-a980-d7e18271dc2a");
	/** Same nodes and edges as NETWORK_ID, but the nodes already have querynode and querynode(1) attributes (CX2 only). */
	public static UUID QUERYNODE_ATTRS_NETWORK_ID = UUID.fromString("bfd99378-850a-4709-b432-f47c99b3c44d");
	/** Same nodes and edges as NETWORK_ID, but the nodes have no attributes and attributeDeclarations has no nodes entry (CX2 only). */
	public static UUID NO_NODE_DECLARATIONS_NETWORK_ID = UUID.fromString("e26de1e2-687e-46dc-b97d-761dae861dff");
	/** Same nodes and edges as NETWORK_ID, but nothing has attributes and there is no attributeDeclarations aspect (CX2 only). */
	public static UUID NO_DECLARATIONS_NETWORK_ID = UUID.fromString("37ce09a2-5339-4aa8-9bb6-e6e762388b3c");
    
    @BeforeAll
    public static void setUp() {
		File file = new File("src" + File.separator + "test" + File.separator + "resources");
		NetworkQueryManager.setDataFilePathPrefix(file.getAbsolutePath() + File.separator);
    }
    
    @AfterAll
    public static void tearDown() {
		NetworkQueryManager.setDataFilePathPrefix(ORIG_PATH_PREFIX);
    }
	
	@Test
	public void testNeighbourHoodQueryOnB() throws IOException, NdexException {
		SimplePathQuery pathQuery = new SimplePathQuery();
		pathQuery.setSearchDepth(1);
		pathQuery.setSearchString("B");

		NetworkQueryManager query = new NetworkQueryManager(NETWORK_ID, pathQuery);
		ByteArrayOutputStream bos = new ByteArrayOutputStream();
		HashSet<Long> nodeIds = new HashSet<>();
		nodeIds.add(157L);
		query.neighbourhoodQuery(bos, nodeIds);
		
		ByteArrayInputStream bis = new ByteArrayInputStream(bos.toByteArray());
		NiceCXNetworkReader reader = new NiceCXNetworkReader();
		NiceCXNetwork net = reader.readNiceCXNetwork(bis);
		
		HashMap<String, String> netAttrs = new HashMap<>();
		for (NetworkAttributesElement nae : net.getNetworkAttributes()){
			netAttrs.put(nae.getName(), nae.getValue());
		}
		assertEquals("Neighborhood  query result on network - NetworkQueryModes", netAttrs.get("name"));
		assertEquals((String)"NDEx Neighborhood Query/v1.1 (Depth=1; Query terms=\"B\")",
				(String)netAttrs.get("prov:wasGeneratedBy"));
		Map<Long, NodesElement> nodes = net.getNodes();
		assertEquals(5, nodes.size());

		assertEquals("B", nodes.get(157L).getNodeName());
		assertEquals("C", nodes.get(163L).getNodeName());
		assertEquals("F", nodes.get(159L).getNodeName());
		assertEquals("E", nodes.get(155L).getNodeName());
		assertEquals("A", nodes.get(165L).getNodeName());
		
		Map<Long, EdgesElement> edges = net.getEdges();
		assertEquals(7, edges.size());
		assertEquals(edges.get(179L).getSource(), (Long)163L);
		assertEquals(edges.get(179L).getTarget(), (Long)165L);
		assertEquals(edges.get(179L).getInteraction(), "interacts with");
		
		assertEquals(edges.get(171L).getSource(), (Long)157L);
		assertEquals(edges.get(171L).getTarget(), (Long)165L);
		assertEquals(edges.get(171L).getInteraction(), "interacts with");
		
		assertEquals(edges.get(181L).getSource(), (Long)165L);
		assertEquals(edges.get(181L).getTarget(), (Long)159L);
		assertEquals(edges.get(181L).getInteraction(), "interacts with");
		
		assertEquals(edges.get(175L).getSource(), (Long)163L);
		assertEquals(edges.get(175L).getTarget(), (Long)159L);
		assertEquals(edges.get(175L).getInteraction(), "interacts with");
		
		assertEquals(edges.get(173L).getSource(), (Long)163L);
		assertEquals(edges.get(173L).getTarget(), (Long)157L);
		assertEquals(edges.get(173L).getInteraction(), "interacts with");
		
		assertEquals(edges.get(169L).getSource(), (Long)157L);
		assertEquals(edges.get(169L).getTarget(), (Long)159L);
		assertEquals(edges.get(169L).getInteraction(), "interacts with");
		
		assertEquals(edges.get(167L).getSource(), (Long)157L);
		assertEquals(edges.get(167L).getTarget(), (Long)155L);
		assertEquals(edges.get(167L).getInteraction(), "interacts with");
	}
	
	@Test
	public void testNeighbourHoodQueryCX2OnB() throws IOException, NdexException {
		SimplePathQuery pathQuery = new SimplePathQuery();
		pathQuery.setSearchDepth(1);
		pathQuery.setSearchString("B");

		NetworkQueryManager query = new NetworkQueryManager(NETWORK_ID, pathQuery);
		ByteArrayOutputStream bos = new ByteArrayOutputStream();
		HashSet<Long> nodeIds = new HashSet<>();
		nodeIds.add(157L);
		query.neighbourhoodQueryCX2(bos, nodeIds, true);
		
		ByteArrayInputStream bis = new ByteArrayInputStream(bos.toByteArray());
		Cx2Network net = new Cx2Network(bis);
		
		assertEquals("NDEx Neighborhood Query/v1.1 (Depth=1; Query terms=\"B\")",
				net.getNetworkAttributes().getElementObject().get("prov:wasGeneratedBy"));
		assertEquals("Neighborhood query on network - NetworkQueryModes",
				net.getNetworkAttributes().getElementObject().get("name"));
		
		Map<Long, CxNode> nodes = net.getNodes();
		assertEquals(5, nodes.size());
		
		assertEquals("A", nodes.get(165L).getNodeName(net.getAttributeDeclarations().getAttributesInAspect(CxNode.ASPECT_NAME)));
		assertEquals(nodes.get(165L).getX(), -235.0, 0.01);
		assertEquals(nodes.get(165L).getY(), -83.0, 0.01);
		assertNull(nodes.get(165L).getZ());
		
		assertEquals("B", nodes.get(157L).getNodeName(net.getAttributeDeclarations().getAttributesInAspect(CxNode.ASPECT_NAME)));
		assertEquals("C", nodes.get(163L).getNodeName(net.getAttributeDeclarations().getAttributesInAspect(CxNode.ASPECT_NAME)));
		assertEquals("E", nodes.get(155L).getNodeName(net.getAttributeDeclarations().getAttributesInAspect(CxNode.ASPECT_NAME)));
		assertEquals("F", nodes.get(159L).getNodeName(net.getAttributeDeclarations().getAttributesInAspect(CxNode.ASPECT_NAME)));
		
		Map<Long, CxEdge> edges = net.getEdges();
		assertEquals(7, edges.size());
		assertEquals(edges.get(179L).getSource(), (Long)163L);
		assertEquals(edges.get(179L).getTarget(), (Long)165L);
		assertEquals(edges.get(179L).getInteraction(net.getAttributeDeclarations().getAttributesInAspect(CxEdge.ASPECT_NAME)), "interacts with");
		
		assertEquals(edges.get(171L).getSource(), (Long)157L);
		assertEquals(edges.get(171L).getTarget(), (Long)165L);
		assertEquals(edges.get(171L).getInteraction(net.getAttributeDeclarations().getAttributesInAspect(CxEdge.ASPECT_NAME)), "interacts with");
		
		assertEquals(edges.get(181L).getSource(), (Long)165L);
		assertEquals(edges.get(181L).getTarget(), (Long)159L);
		assertEquals(edges.get(181L).getInteraction(net.getAttributeDeclarations().getAttributesInAspect(CxEdge.ASPECT_NAME)), "interacts with");
		
		assertEquals(edges.get(175L).getSource(), (Long)163L);
		assertEquals(edges.get(175L).getTarget(), (Long)159L);
		assertEquals(edges.get(175L).getInteraction(net.getAttributeDeclarations().getAttributesInAspect(CxEdge.ASPECT_NAME)), "interacts with");
		
		assertEquals(edges.get(173L).getSource(), (Long)163L);
		assertEquals(edges.get(173L).getTarget(), (Long)157L);
		assertEquals(edges.get(173L).getInteraction(net.getAttributeDeclarations().getAttributesInAspect(CxEdge.ASPECT_NAME)), "interacts with");
		
		assertEquals(edges.get(169L).getSource(), (Long)157L);
		assertEquals(edges.get(169L).getTarget(), (Long)159L);
		assertEquals(edges.get(169L).getInteraction(net.getAttributeDeclarations().getAttributesInAspect(CxEdge.ASPECT_NAME)), "interacts with");
		
		assertEquals(edges.get(167L).getSource(), (Long)157L);
		assertEquals(edges.get(167L).getTarget(), (Long)155L);
		assertEquals(edges.get(167L).getInteraction(net.getAttributeDeclarations().getAttributesInAspect(CxEdge.ASPECT_NAME)), "interacts with");
		
	}
	
	@Test
	public void testInterConnectQueryOnAandBDepth1() throws IOException, NdexException {
		SimplePathQuery pathQuery = new SimplePathQuery();
		pathQuery.setSearchDepth(1);
		pathQuery.setSearchString("A B");

		NetworkQueryManager query = new NetworkQueryManager(NETWORK_ID, pathQuery);
		ByteArrayOutputStream bos = new ByteArrayOutputStream();
		HashSet<Long> nodeIds = new HashSet<>();
		nodeIds.add(165L);
		nodeIds.add(157L);
		query.interConnectQuery(bos, nodeIds);
		
		ByteArrayInputStream bis = new ByteArrayInputStream(bos.toByteArray());
		NiceCXNetworkReader reader = new NiceCXNetworkReader();
		NiceCXNetwork net = reader.readNiceCXNetwork(bis);
		
		HashMap<String, String> netAttrs = new HashMap<>();
		for (NetworkAttributesElement nae : net.getNetworkAttributes()){
			netAttrs.put(nae.getName(), nae.getValue());
		}
		assertEquals("Direct query result on network - NetworkQueryModes", netAttrs.get("name"));
		assertEquals((String)"NDEx Direct Query/v1.1 (Query terms=\"A B\")",
				(String)netAttrs.get("prov:wasGeneratedBy"));
		Map<Long, NodesElement> nodes = net.getNodes();
		assertEquals(2, nodes.size());

		assertEquals("B", nodes.get(157L).getNodeName());

		assertEquals("A", nodes.get(165L).getNodeName());
		
		Map<Long, EdgesElement> edges = net.getEdges();
		assertEquals(1, edges.size());
		
		assertEquals(edges.get(171L).getSource(), (Long)157L);
		assertEquals(edges.get(171L).getTarget(), (Long)165L);
		assertEquals(edges.get(171L).getInteraction(), "interacts with");
	}
	
	@Test
	public void testinterConnectQueryCX2OnAandBdepth1() throws IOException, NdexException {
		SimplePathQuery pathQuery = new SimplePathQuery();
		pathQuery.setSearchDepth(1);
		pathQuery.setSearchString("A B");

		NetworkQueryManager query = new NetworkQueryManager(NETWORK_ID, pathQuery);
		ByteArrayOutputStream bos = new ByteArrayOutputStream();
		HashSet<Long> nodeIds = new HashSet<>();
		nodeIds.add(165L);
		nodeIds.add(157L);
		query.interConnectQueryCX2(bos, nodeIds, true);
		
		ByteArrayInputStream bis = new ByteArrayInputStream(bos.toByteArray());
		Cx2Network net = new Cx2Network(bis);
		
		assertEquals("NDEx Direct Query/v1.1 (Depth=1; Query terms=\"A B\")",
				net.getNetworkAttributes().getElementObject().get("prov:wasGeneratedBy"));
		assertEquals("Direct query on network - NetworkQueryModes",
				net.getNetworkAttributes().getElementObject().get("name"));
		
		Map<Long, CxNode> nodes = net.getNodes();
		assertEquals(2, nodes.size());
		
		assertEquals("A", nodes.get(165L).getNodeName(net.getAttributeDeclarations().getAttributesInAspect(CxNode.ASPECT_NAME)));
		assertEquals(nodes.get(165L).getX(), -235.0, 0.01);
		assertEquals(nodes.get(165L).getY(), -83.0, 0.01);
		assertNull(nodes.get(165L).getZ());
		
		assertEquals("B", nodes.get(157L).getNodeName(net.getAttributeDeclarations().getAttributesInAspect(CxNode.ASPECT_NAME)));
		
		Map<Long, CxEdge> edges = net.getEdges();
		assertEquals(1, edges.size());
		
		assertEquals(edges.get(171L).getSource(), (Long)157L);
		assertEquals(edges.get(171L).getTarget(), (Long)165L);
		assertEquals(edges.get(171L).getInteraction(net.getAttributeDeclarations().getAttributesInAspect(CxEdge.ASPECT_NAME)), "interacts with");
		
	}
	
	
	@Test
	public void testInterConnectQueryOnAandBDepth2() throws IOException, NdexException {
		SimplePathQuery pathQuery = new SimplePathQuery();
		pathQuery.setSearchDepth(2);
		pathQuery.setSearchString("A B");

		NetworkQueryManager query = new NetworkQueryManager(NETWORK_ID, pathQuery);
		ByteArrayOutputStream bos = new ByteArrayOutputStream();
		HashSet<Long> nodeIds = new HashSet<>();
		nodeIds.add(165L);
		nodeIds.add(157L);
		query.interConnectQuery(bos, nodeIds);
		
		ByteArrayInputStream bis = new ByteArrayInputStream(bos.toByteArray());
		NiceCXNetworkReader reader = new NiceCXNetworkReader();
		NiceCXNetwork net = reader.readNiceCXNetwork(bis);
		
		HashMap<String, String> netAttrs = new HashMap<>();
		for (NetworkAttributesElement nae : net.getNetworkAttributes()){
			netAttrs.put(nae.getName(), nae.getValue());
		}
		assertEquals("Interconnect query result on network - NetworkQueryModes", netAttrs.get("name"));
		assertEquals((String)"NDEx Interconnect Query/v1.1 (Query=\"A B\")",
				(String)netAttrs.get("prov:wasGeneratedBy"));
		Map<Long, NodesElement> nodes = net.getNodes();
		assertEquals(4, nodes.size());

		assertEquals("B", nodes.get(157L).getNodeName());
		assertEquals("C", nodes.get(163L).getNodeName());
		assertEquals("F", nodes.get(159L).getNodeName());
		assertEquals("A", nodes.get(165L).getNodeName());
		
		Map<Long, EdgesElement> edges = net.getEdges();
		assertEquals(6, edges.size());
		assertEquals(edges.get(179L).getSource(), (Long)163L);
		assertEquals(edges.get(179L).getTarget(), (Long)165L);
		assertEquals(edges.get(179L).getInteraction(), "interacts with");
		
		assertEquals(edges.get(171L).getSource(), (Long)157L);
		assertEquals(edges.get(171L).getTarget(), (Long)165L);
		assertEquals(edges.get(171L).getInteraction(), "interacts with");
		
		assertEquals(edges.get(181L).getSource(), (Long)165L);
		assertEquals(edges.get(181L).getTarget(), (Long)159L);
		assertEquals(edges.get(181L).getInteraction(), "interacts with");
		
		assertEquals(edges.get(175L).getSource(), (Long)163L);
		assertEquals(edges.get(175L).getTarget(), (Long)159L);
		assertEquals(edges.get(175L).getInteraction(), "interacts with");
		
		assertEquals(edges.get(173L).getSource(), (Long)163L);
		assertEquals(edges.get(173L).getTarget(), (Long)157L);
		assertEquals(edges.get(173L).getInteraction(), "interacts with");
		
		assertEquals(edges.get(169L).getSource(), (Long)157L);
		assertEquals(edges.get(169L).getTarget(), (Long)159L);
		assertEquals(edges.get(169L).getInteraction(), "interacts with");
		
	}
	
	@Test
	public void testinterConnectQueryCX2OnAandBdepth2() throws IOException, NdexException {
		SimplePathQuery pathQuery = new SimplePathQuery();
		pathQuery.setSearchDepth(2);
		pathQuery.setSearchString("A B");

		NetworkQueryManager query = new NetworkQueryManager(NETWORK_ID, pathQuery);
		ByteArrayOutputStream bos = new ByteArrayOutputStream();
		HashSet<Long> nodeIds = new HashSet<>();
		nodeIds.add(165L);
		nodeIds.add(157L);
		query.interConnectQueryCX2(bos, nodeIds, true);
		
		ByteArrayInputStream bis = new ByteArrayInputStream(bos.toByteArray());
		Cx2Network net = new Cx2Network(bis);
		
		assertEquals("NDEx Interconnect Query/v1.1 (Depth=2; Query terms=\"A B\")",
				net.getNetworkAttributes().getElementObject().get("prov:wasGeneratedBy"));
		assertEquals("Interconnect query on network - NetworkQueryModes",
				net.getNetworkAttributes().getElementObject().get("name"));
		
		Map<Long, CxNode> nodes = net.getNodes();
		assertEquals(4, nodes.size());
		
		assertEquals("A", nodes.get(165L).getNodeName(net.getAttributeDeclarations().getAttributesInAspect(CxNode.ASPECT_NAME)));
		assertEquals(nodes.get(165L).getX(), -235.0, 0.01);
		assertEquals(nodes.get(165L).getY(), -83.0, 0.01);
		assertNull(nodes.get(165L).getZ());
		
		assertEquals("B", nodes.get(157L).getNodeName(net.getAttributeDeclarations().getAttributesInAspect(CxNode.ASPECT_NAME)));
		assertEquals("C", nodes.get(163L).getNodeName(net.getAttributeDeclarations().getAttributesInAspect(CxNode.ASPECT_NAME)));
		assertEquals("F", nodes.get(159L).getNodeName(net.getAttributeDeclarations().getAttributesInAspect(CxNode.ASPECT_NAME)));
		
		Map<Long, CxEdge> edges = net.getEdges();
		assertEquals(6, edges.size());
		assertEquals(edges.get(179L).getSource(), (Long)163L);
		assertEquals(edges.get(179L).getTarget(), (Long)165L);
		assertEquals(edges.get(179L).getInteraction(net.getAttributeDeclarations().getAttributesInAspect(CxEdge.ASPECT_NAME)), "interacts with");
		
		assertEquals(edges.get(171L).getSource(), (Long)157L);
		assertEquals(edges.get(171L).getTarget(), (Long)165L);
		assertEquals(edges.get(171L).getInteraction(net.getAttributeDeclarations().getAttributesInAspect(CxEdge.ASPECT_NAME)), "interacts with");
		
		assertEquals(edges.get(181L).getSource(), (Long)165L);
		assertEquals(edges.get(181L).getTarget(), (Long)159L);
		assertEquals(edges.get(181L).getInteraction(net.getAttributeDeclarations().getAttributesInAspect(CxEdge.ASPECT_NAME)), "interacts with");
		
		assertEquals(edges.get(175L).getSource(), (Long)163L);
		assertEquals(edges.get(175L).getTarget(), (Long)159L);
		assertEquals(edges.get(175L).getInteraction(net.getAttributeDeclarations().getAttributesInAspect(CxEdge.ASPECT_NAME)), "interacts with");
		
		assertEquals(edges.get(173L).getSource(), (Long)163L);
		assertEquals(edges.get(173L).getTarget(), (Long)157L);
		assertEquals(edges.get(173L).getInteraction(net.getAttributeDeclarations().getAttributesInAspect(CxEdge.ASPECT_NAME)), "interacts with");
		
		assertEquals(edges.get(169L).getSource(), (Long)157L);
		assertEquals(edges.get(169L).getTarget(), (Long)159L);
		assertEquals(edges.get(169L).getInteraction(net.getAttributeDeclarations().getAttributesInAspect(CxEdge.ASPECT_NAME)), "interacts with");
		
	}
	

	/**
	 * Node B (157), A (165) and D (161) each link to their own support. A 1-step
	 * neighborhood query on B returns every node except D, so the result must keep
	 * the links and supports of B and A and drop those of D.
	 */
	@Test
	public void testNeighbourHoodQueryCX2KeepsNodeSupports() throws IOException, NdexException {
		SimplePathQuery pathQuery = new SimplePathQuery();
		pathQuery.setSearchDepth(1);
		pathQuery.setSearchString("B");

		NetworkQueryManager query = new NetworkQueryManager(NODE_SUPPORTS_NETWORK_ID, pathQuery);
		ByteArrayOutputStream bos = new ByteArrayOutputStream();
		HashSet<Long> nodeIds = new HashSet<>();
		nodeIds.add(157L);
		query.neighbourhoodQueryCX2(bos, nodeIds, true);

		Cx2Network net = new Cx2Network(new ByteArrayInputStream(bos.toByteArray()));

		assertEquals(Set.of(155L, 157L, 159L, 163L, 165L), net.getNodes().keySet());

		Collection<CxOpaqueAspectElement> links = net.getOpaqueAspects().get(NodeSupportLinksElement.ASPECT_NAME);
		assertNotNull("nodeSupports aspect is missing from the query result", links);
		Map<Long, Set<Long>> supportIdsByNode = new HashMap<>();
		for (CxOpaqueAspectElement link : links) {
			Set<Long> supportIds = toLongSet(link.getElementObject().get("supports"));
			for (Long nodeId : toLongSet(link.getElementObject().get("po"))) {
				supportIdsByNode.computeIfAbsent(nodeId, k -> new HashSet<>()).addAll(supportIds);
			}
		}
		assertEquals(Map.of(157L, Set.of(1L), 165L, Set.of(2L)), supportIdsByNode);

		Collection<CxOpaqueAspectElement> supports = net.getOpaqueAspects().get(SupportElement.ASPECT_NAME);
		assertNotNull("supports aspect is missing from the query result", supports);
		Map<Long, Object> supportTextById = new HashMap<>();
		for (CxOpaqueAspectElement support : supports) {
			supportTextById.put(((Number) support.getElementObject().get("@id")).longValue(),
					support.getElementObject().get("text"));
		}
		assertEquals(Map.of(1L, "support for B", 2L, "support for A"), supportTextById);
	}

	/**
	 * The network already declares the node attributes querynode and querynode(1),
	 * which is what a saved result of querying a saved query result looks like.
	 * The existing querynode attribute must be renamed to the next free name,
	 * querynode(2), and the query must finish.
	 */
	@Test
	public void testNeighbourHoodQueryCX2RenamesQuerynodeToNextFreeName() throws IOException {
		SimplePathQuery pathQuery = new SimplePathQuery();
		pathQuery.setSearchDepth(1);
		pathQuery.setSearchString("B");

		NetworkQueryManager query = new NetworkQueryManager(QUERYNODE_ATTRS_NETWORK_ID, pathQuery);
		ByteArrayOutputStream bos = new ByteArrayOutputStream();
		HashSet<Long> nodeIds = new HashSet<>();
		nodeIds.add(157L);
		assertTimeoutPreemptively(Duration.ofSeconds(10),
				() -> query.neighbourhoodQueryCX2(bos, nodeIds, true),
				"the query did not finish");

		Cx2Network net = new Cx2Network(new ByteArrayInputStream(bos.toByteArray()));

		assertEquals(Set.of("name", "querynode", "querynode(1)", "querynode(2)"),
				net.getAttributeDeclarations().getAttributesInAspect(CxNode.ASPECT_NAME).keySet());

		Map<String, Object> queryNodeAttrs = net.getNodes().get(157L).getAttributes();
		assertEquals(Boolean.TRUE, queryNodeAttrs.get("querynode"));
		assertEquals("the old querynode value should move to querynode(2)",
				Boolean.TRUE, queryNodeAttrs.get("querynode(2)"));
	}

	/**
	 * A direct query returns only the query nodes, so every node must be flagged.
	 */
	@Test
	public void testDirectQueryCX2FlagsQueryNodes() throws IOException, NdexException {
		Cx2Network net = runInterConnectQueryCX2(NETWORK_ID, 1, 165L, 157L);

		assertEquals(Set.of(157L, 165L), net.getNodes().keySet());
		assertEquals(Set.of(157L, 165L), flaggedNodeIds(net));
	}

	/**
	 * A and B are the query nodes; C and F link them. Only A and B must be flagged.
	 */
	@Test
	public void testInterConnectQueryCX2FlagsOnlyQueryNodes() throws IOException, NdexException {
		Cx2Network net = runInterConnectQueryCX2(NETWORK_ID, 2, 165L, 157L);

		assertEquals(Set.of(157L, 159L, 163L, 165L), net.getNodes().keySet());
		assertEquals(Set.of(157L, 165L), flaggedNodeIds(net));
	}

	/**
	 * In this network B already has querynode=true and the name querynode(1) is taken,
	 * so the old attribute is renamed to querynode(2). B is a query node here: it keeps
	 * its old value under the new name and is flagged again. A has no old value and
	 * must not get an empty one.
	 */
	@Test
	public void testDirectQueryCX2RenamesExistingQuerynodeAttribute() throws IOException, NdexException {
		Cx2Network net = runInterConnectQueryCX2(QUERYNODE_ATTRS_NETWORK_ID, 1, 165L, 157L);

		assertEquals(Set.of(157L, 165L), flaggedNodeIds(net));
		assertEquals(Boolean.TRUE, net.getNodes().get(157L).getAttributes().get("querynode(2)"));
		assertFalse(net.getNodes().get(165L).getAttributes().containsKey("querynode(2)"));
	}

	/**
	 * A and F are the query nodes; B and C link them. B has querynode=true from an
	 * earlier query but is not a query node now: its old value must move to
	 * querynode(2) and it must not be flagged.
	 */
	@Test
	public void testInterConnectQueryCX2DoesNotFlagNodeWithOldQuerynodeValue() throws IOException, NdexException {
		Cx2Network net = runInterConnectQueryCX2(QUERYNODE_ATTRS_NETWORK_ID, 2, 165L, 159L);

		assertEquals(Set.of(157L, 159L, 163L, 165L), net.getNodes().keySet());
		assertEquals(Set.of(159L, 165L), flaggedNodeIds(net));
		assertEquals(Boolean.TRUE, net.getNodes().get(157L).getAttributes().get("querynode(2)"));
		assertEquals(Boolean.TRUE, net.getNodes().get(163L).getAttributes().get("querynode(1)"));
	}

	/**
	 * Same situation for a neighborhood query: A is the query node, and its neighbor B
	 * has querynode=true from an earlier query.
	 */
	@Test
	public void testNeighbourHoodQueryCX2DoesNotFlagNodeWithOldQuerynodeValue() throws IOException, NdexException {
		SimplePathQuery pathQuery = new SimplePathQuery();
		pathQuery.setSearchDepth(1);

		NetworkQueryManager query = new NetworkQueryManager(QUERYNODE_ATTRS_NETWORK_ID, pathQuery);
		ByteArrayOutputStream bos = new ByteArrayOutputStream();
		HashSet<Long> nodeIds = new HashSet<>();
		nodeIds.add(165L);
		query.neighbourhoodQueryCX2(bos, nodeIds, true);
		Cx2Network net = new Cx2Network(new ByteArrayInputStream(bos.toByteArray()));

		assertEquals(Set.of(157L, 159L, 163L, 165L), net.getNodes().keySet());
		assertEquals(Set.of(165L), flaggedNodeIds(net));
		assertEquals(Boolean.TRUE, net.getNodes().get(157L).getAttributes().get("querynode(2)"));
		assertFalse(net.getNodes().get(165L).getAttributes().containsKey("querynode(2)"));
	}

	/** The networks whose nodes have no attributes, so that nothing declares node attributes. */
	static Stream<UUID> networksWithoutNodeAttributeDeclarations() {
		return Stream.of(NO_NODE_DECLARATIONS_NETWORK_ID, NO_DECLARATIONS_NETWORK_ID);
	}

	/**
	 * A 1-step neighborhood query on B must finish on a network without node attribute
	 * declarations, declare querynode and flag B.
	 */
	@ParameterizedTest
	@MethodSource("networksWithoutNodeAttributeDeclarations")
	public void testNeighbourHoodQueryCX2WithoutNodeAttributeDeclarations(UUID networkId) throws IOException, NdexException {
		SimplePathQuery pathQuery = new SimplePathQuery();
		pathQuery.setSearchDepth(1);

		NetworkQueryManager query = new NetworkQueryManager(networkId, pathQuery);
		ByteArrayOutputStream bos = new ByteArrayOutputStream();
		query.neighbourhoodQueryCX2(bos, new HashSet<>(Set.of(157L)), true);
		Cx2Network net = new Cx2Network(new ByteArrayInputStream(bos.toByteArray()));

		assertEquals(Set.of(155L, 157L, 159L, 163L, 165L), net.getNodes().keySet());
		assertEquals(7, net.getEdges().size());
		assertQuerynodeIsTheOnlyNodeAttribute(net);
		assertEquals(Set.of(157L), flaggedNodeIds(net));
	}

	/** Same for a direct query on A and B. */
	@ParameterizedTest
	@MethodSource("networksWithoutNodeAttributeDeclarations")
	public void testDirectQueryCX2WithoutNodeAttributeDeclarations(UUID networkId) throws IOException, NdexException {
		Cx2Network net = runInterConnectQueryCX2(networkId, 1, 165L, 157L);

		assertEquals(Set.of(157L, 165L), net.getNodes().keySet());
		assertEquals(1, net.getEdges().size());
		assertQuerynodeIsTheOnlyNodeAttribute(net);
		assertEquals(Set.of(157L, 165L), flaggedNodeIds(net));
	}

	/** Same for an interconnect query on A and B, which C and F link. */
	@ParameterizedTest
	@MethodSource("networksWithoutNodeAttributeDeclarations")
	public void testInterConnectQueryCX2WithoutNodeAttributeDeclarations(UUID networkId) throws IOException, NdexException {
		Cx2Network net = runInterConnectQueryCX2(networkId, 2, 165L, 157L);

		assertEquals(Set.of(157L, 159L, 163L, 165L), net.getNodes().keySet());
		assertEquals(6, net.getEdges().size());
		assertQuerynodeIsTheOnlyNodeAttribute(net);
		assertEquals(Set.of(157L, 165L), flaggedNodeIds(net));
	}

	/** A query on a network that is not on disk fails before anything is written. The result is still a document with a status. */
	@ParameterizedTest
	@MethodSource("queries")
	public void testQueryOnMissingNetworkEndsWithFailedStatus(String name, boolean cx2, int depth, QueryRun queryRun) throws IOException {
		UUID missing = UUID.fromString("0c0c0c0c-0000-4000-8000-000000000001");
		NetworkQueryManager query = new NetworkQueryManager(missing, pathQuery(depth));
		ByteArrayOutputStream out = new ByteArrayOutputStream();

		FileNotFoundException e = assertThrows(FileNotFoundException.class, () -> queryRun.run(query, out));

		assertEquals("Network " + missing + " has no " + (cx2 ? "CX2" : "CX1") + " aspects on disk.", e.getMessage());
		String error = "The query failed because the aspect files of the network could not be read. The result is incomplete."
				+ " Reference: " + query.getFailureReference();
		JsonNode cx = new ObjectMapper().reader().with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readTree(out.toByteArray());
		if (cx2) {
			assertEquals("[{\"CXVersion\":\"2.0\",\"hasFragments\":true},{\"metaData\":[]},"
					+ "{\"success\":false,\"error\":\"" + error + "\"}]", cx.toString());
		} else {
			assertEquals("[{\"numberVerification\":[{\"longNumber\":281474976710655}]},"
					+ "{\"status\":[{\"error\":\"" + error + "\",\"success\":false}]}]", cx.toString());
		}
	}

	@FunctionalInterface
	interface QueryRun {
		void run(NetworkQueryManager query, OutputStream out) throws IOException, NdexException;
	}

	/** Every way into the query engine that the service uses, in both formats: the name, the format, the search depth and the call. */
	static Stream<Arguments> queries() {
		Set<Long> nodeIds = Set.of(165L, 157L);
		return Stream.of(
				Arguments.of("neighborhood", false, 1, (QueryRun) (query, out) -> query.neighbourhoodQuery(out, nodeIds)),
				Arguments.of("direct", false, 1, (QueryRun) (query, out) -> query.interConnectQuery(out, nodeIds)),
				Arguments.of("interconnect", false, 2, (QueryRun) (query, out) -> query.interConnectQuery(out, nodeIds)),
				Arguments.of("neighborhood", true, 1, (QueryRun) (query, out) -> query.neighbourhoodQueryCX2(out, nodeIds, false)),
				Arguments.of("direct", true, 1, (QueryRun) (query, out) -> query.interConnectQueryCX2(out, nodeIds, false)),
				Arguments.of("interconnect", true, 2, (QueryRun) (query, out) -> query.interConnectQueryCX2(out, nodeIds, false)));
	}

	private static SimplePathQuery pathQuery(int depth) {
		SimplePathQuery pathQuery = new SimplePathQuery();
		pathQuery.setSearchDepth(depth);
		pathQuery.setSearchString("A B");
		return pathQuery;
	}

	/**
	 * The four methods that run a query, each at the depths 0, 1 and 2, on node ids in a set that
	 * can't be changed. A neighborhood query follows no edge at depth 0. The other two methods run
	 * the direct query below depth 2 and the interconnect query from there. 999999 is not a node
	 * of the network.
	 */
	static Stream<Arguments> queriesOnNodeIdsThatCannotBeChanged() {
		Set<Long> nodeIds = Set.of(157L, 165L, 999999L);
		return Stream.of(0, 1, 2).flatMap(depth -> Stream.of(
				Arguments.of("neighbourhoodQuery", false, depth, (QueryRun) (query, out) -> query.neighbourhoodQuery(out, nodeIds)),
				Arguments.of("interConnectQuery", false, depth, (QueryRun) (query, out) -> query.interConnectQuery(out, nodeIds)),
				Arguments.of("neighbourhoodQueryCX2", true, depth, (QueryRun) (query, out) -> query.neighbourhoodQueryCX2(out, nodeIds, false)),
				Arguments.of("interConnectQueryCX2", true, depth, (QueryRun) (query, out) -> query.interConnectQueryCX2(out, nodeIds, false))));
	}

	/**
	 * A query leaves the node ids of the caller as they are, so the caller can pass a set that
	 * can't be changed, which throws when a query tries. The neighborhood queries add the nodes
	 * they reach to the nodes of the result, and the CX1 queries take out an id that is not a node
	 * of the network. Both have to be done in a set of the query's own.
	 */
	@ParameterizedTest(name = "{0} at depth {2}")
	@MethodSource("queriesOnNodeIdsThatCannotBeChanged")
	public void testQueryLeavesTheNodeIdsOfTheCallerAsTheyAre(String name, boolean cx2, int depth, QueryRun queryRun)
			throws IOException, NdexException {
		ByteArrayOutputStream out = new ByteArrayOutputStream();

		queryRun.run(new NetworkQueryManager(NETWORK_ID, pathQuery(depth)), out);

		JsonNode cx = new ObjectMapper().reader().with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readTree(out.toByteArray());
		JsonNode last = cx.get(cx.size() - 1);
		assertTrue("The result ends with " + last, last.path("status").path(0).path("success").asBoolean());
		Set<Long> nodes = new HashSet<>();
		for (JsonNode fragment : cx) {
			for (JsonNode node : fragment.path("nodes"))
				nodes.add(node.get(cx2 ? "id" : "@id").asLong());
		}
		assertTrue("The query nodes are in the result: " + nodes, nodes.containsAll(Set.of(157L, 165L)));
		assertFalse("An id that is not a node of the network is in the result: " + nodes, nodes.contains(999999L));
	}

	/** The output is gone, for example because the caller closed the connection. The failure of the query is what is thrown. */
	@ParameterizedTest
	@MethodSource("queries")
	public void testFailureIsThrownWhenTheOutputCannotBeWritten(String name, boolean cx2, int depth, QueryRun queryRun) {
		OutputStream closed = new OutputStream() {
			@Override
			public void write(int b) throws IOException {
				throw new IOException("Pipe closed");
			}
		};

		IOException e = assertThrows(IOException.class, () -> queryRun.run(new NetworkQueryManager(NETWORK_ID, pathQuery(depth)), closed));

		assertEquals("Pipe closed", e.getMessage());
	}

	@Test
	public void testHasAspects() {
		assertTrue(NetworkQueryManager.hasAspects(NETWORK_ID, false));
		assertTrue(NetworkQueryManager.hasAspects(NETWORK_ID, true));
		assertFalse(NetworkQueryManager.hasAspects(NO_DECLARATIONS_NETWORK_ID, false));
		assertTrue(NetworkQueryManager.hasAspects(NO_DECLARATIONS_NETWORK_ID, true));
		UUID missing = UUID.fromString("0c0c0c0c-0000-4000-8000-000000000001");
		assertFalse(NetworkQueryManager.hasAspects(missing, false));
		assertFalse(NetworkQueryManager.hasAspects(missing, true));
	}

	// The error of a failed query is one of three sentences and a reference. The tests below compare the whole error,
	// so they also show that nothing of the exception is in it: no path, no class name and no value of the network.
	private static final String REFERENCE = "0a1b2c3d";
	private static final String PARSE_ERROR = "The query failed because an aspect file of the network could not be parsed."
			+ " The result is incomplete. Reference: 0a1b2c3d";
	private static final String READ_ERROR = "The query failed because the aspect files of the network could not be read."
			+ " The result is incomplete. Reference: 0a1b2c3d";
	private static final String INTERNAL_ERROR = "The query failed on the server with an internal error."
			+ " The result is incomplete. Reference: 0a1b2c3d";
	private static final String SECRET_PATH = "/opt/ndex/data/5d186918-4dfd-11ef-a7fd-005056ae23aa/aspects_cx2/nodes";

	/** The exceptions are the ones an AspectIterator throws: when it opens a file, and wrapped in a RuntimeException when it reads on. */
	@Test
	public void testErrorMessageForAnAspectFileThatCannotBeParsed() {
		JsonParseException notJson = new JsonParseException((JsonParser) null, "Unrecognized token 'secret-value': was expecting (JSON String, Number)");
		assertEquals(PARSE_ERROR, NetworkQueryManager.errorMessageFor(notJson, REFERENCE));
		assertEquals(PARSE_ERROR, NetworkQueryManager.errorMessageFor(new RuntimeException(notJson.getMessage(), notJson), REFERENCE));

		MismatchedInputException wrongType = MismatchedInputException.from((JsonParser) null, Long.class,
				"Cannot deserialize value of type `java.lang.Long` from String \"secret-value\" (through reference chain: org.ndexbio.cx2.aspect.element.core.CxNode[\"id\"])");
		assertEquals(PARSE_ERROR, NetworkQueryManager.errorMessageFor(wrongType, REFERENCE));
		assertEquals(PARSE_ERROR, NetworkQueryManager.errorMessageFor(new RuntimeJsonMappingException(wrongType.getMessage(), wrongType), REFERENCE));
	}

	@Test
	public void testErrorMessageForAnAspectFileThatCannotBeRead() {
		assertEquals(READ_ERROR, NetworkQueryManager.errorMessageFor(new NoSuchFileException(SECRET_PATH), REFERENCE));
		assertEquals(READ_ERROR, NetworkQueryManager.errorMessageFor(new AccessDeniedException(SECRET_PATH), REFERENCE));
		assertEquals(READ_ERROR, NetworkQueryManager.errorMessageFor(new FileNotFoundException(SECRET_PATH + " (Permission denied)"), REFERENCE));
		assertEquals(READ_ERROR, NetworkQueryManager.errorMessageFor(new IllegalStateException(new NoSuchFileException(SECRET_PATH)), REFERENCE));
	}

	/** Everything else is an internal error. That includes an NdexException, and an element that can't be written as JSON. */
	@Test
	public void testErrorMessageForAnyOtherFailure() {
		assertEquals(INTERNAL_ERROR, NetworkQueryManager.errorMessageFor(new NullPointerException("Cannot invoke \"java.util.Map.get(Object)\""), REFERENCE));
		assertEquals(INTERNAL_ERROR, NetworkQueryManager.errorMessageFor(new NullPointerException(), REFERENCE));
		assertEquals(INTERNAL_ERROR, NetworkQueryManager.errorMessageFor(new NdexException("Starting new aspect fragment for secret-value is not allowed here."), REFERENCE));
		assertEquals(INTERNAL_ERROR, NetworkQueryManager.errorMessageFor(new IOException("Pipe closed"), REFERENCE));
		assertEquals(INTERNAL_ERROR, NetworkQueryManager.errorMessageFor(
				JsonMappingException.from((JsonGenerator) null, "No serializer found for class org.ndexbio.cx2.aspect.element.core.CxNode"), REFERENCE));
	}

	/** The reference is short enough to read out, and each query has its own. */
	@Test
	public void testFailureReference() {
		NetworkQueryManager first = new NetworkQueryManager(NETWORK_ID, pathQuery(1));
		NetworkQueryManager second = new NetworkQueryManager(NETWORK_ID, pathQuery(1));

		assertTrue(first.getFailureReference(), first.getFailureReference().matches("[0-9a-f]{8}"));
		assertFalse(first.getFailureReference().equals(second.getFailureReference()));
	}

	private static void assertQuerynodeIsTheOnlyNodeAttribute(Cx2Network net) {
		assertEquals(Set.of("querynode"),
				net.getAttributeDeclarations().getAttributesInAspect(CxNode.ASPECT_NAME).keySet());
	}

	private static Cx2Network runInterConnectQueryCX2(UUID networkId, int depth, Long... queryNodeIds)
			throws IOException, NdexException {
		SimplePathQuery pathQuery = new SimplePathQuery();
		pathQuery.setSearchDepth(depth);

		NetworkQueryManager query = new NetworkQueryManager(networkId, pathQuery);
		ByteArrayOutputStream bos = new ByteArrayOutputStream();
		query.interConnectQueryCX2(bos, new HashSet<>(Set.of(queryNodeIds)), true);
		return new Cx2Network(new ByteArrayInputStream(bos.toByteArray()));
	}

	/** Ids of the nodes whose querynode attribute is true. */
	private static Set<Long> flaggedNodeIds(Cx2Network net) {
		Set<Long> result = new HashSet<>();
		for (CxNode node : net.getNodes().values()) {
			if (Boolean.TRUE.equals(node.getAttributes().get("querynode"))) {
				result.add(node.getId());
			}
		}
		return result;
	}

	private static Set<Long> toLongSet(Object jsonArray) {
		Set<Long> result = new HashSet<>();
		for (Object o : (Collection<?>) jsonArray) {
			result.add(((Number) o).longValue());
		}
		return result;
	}
	
}
