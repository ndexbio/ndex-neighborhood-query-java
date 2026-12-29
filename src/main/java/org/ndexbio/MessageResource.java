package org.ndexbio;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.io.PipedInputStream;
import java.io.PipedOutputStream;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;

import jakarta.servlet.ServletInputStream;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.DefaultValue;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;

import org.apache.solr.client.solrj.SolrServerException;
import org.apache.solr.common.SolrDocument;
import org.apache.solr.common.SolrDocumentList;
import org.ndexbio.cxio.util.CxConstants;
import org.ndexbio.model.exceptions.BadRequestException;
import org.ndexbio.model.exceptions.NdexException;
import org.ndexbio.model.exceptions.ObjectNotFoundException;
import org.ndexbio.model.object.SimplePathQuery;
import org.ndexbio.model.tools.SearchUtilities;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@Path("/v1")
public class MessageResource {
	
	public static Logger logger = LoggerFactory.getLogger("MessageResource");

	/**
	 * The CX2 result of a query that has no starting nodes: a network without aspects. 
	 * ndex-object-model has the CX1 one, {@link CxConstants#EMPTY_NETWORK}, and none for CX2.
	 */
	static final String EMPTY_CX2_NETWORK = "[{\"CXVersion\":\"2.0\",\"hasFragments\":false},{\"metaData\":[]},{\"status\":[{\"success\":true}]}]";

	/**
	 * Opens the Solr index of a network. This is how the resource gets to Solr, so that 
	 * the queries which take a search string can be tested without a running Solr server.
	 */
	@FunctionalInterface
	public interface SolrIdxManagerFactory {
		/**
		 * @param networkId the UUID of the network, which is also the name of its Solr collection.
		 * @return a manager for the index of that network. The caller closes it.
		 */
		SingleNetworkSolrIdxManager open(String networkId);
	}

	private final SolrIdxManagerFactory solrIdxManagerFactory;

	/**
	 * Creates a resource that looks up search strings in the Solr server at 
	 * {@link SingleNetworkSolrIdxManager#DEFAULT_SOLR_URL}.
	 */
	public MessageResource() {
		this(SingleNetworkSolrIdxManager::new);
	}

	/**
	 * @param solrIdxManagerFactory opens the Solr index used to resolve a search string to node ids.
	 */
	public MessageResource(SolrIdxManagerFactory solrIdxManagerFactory) {
		this.solrIdxManagerFactory = solrIdxManagerFactory;
	}

  @SuppressWarnings("static-method")
  @GET
  @Path("/status")
  @Produces("application/json")
  public Map<String,String> printMessage() {
     // The build is reported so that a deployment can check that the jar it installed is the
     // one answering.
     Map<String,String> result = new LinkedHashMap<>();
     result.put("status", "online");
     result.put("version", BuildInfo.VERSION);
     result.put("commit", BuildInfo.COMMIT);
     result.put("branch", BuildInfo.BRANCH);
     result.put("buildTime", BuildInfo.TIME);
     // The process id tells the process that systemd started from one that was started by
     // hand and holds the port in its place.
     result.put("pid", String.valueOf(ProcessHandle.current().pid()));
     return result;
  }
  
  
 
  
	@POST
	@Path("/mytest")
	@Produces("application/json")
	@Consumes(MediaType.APPLICATION_JSON)

    public String mytest (@Context HttpServletRequest request/*, InputStream in*/) throws IOException {
	  // String contentType = request.getContentType();
	   ServletInputStream in = request.getInputStream();
	   
	   BufferedReader br = new BufferedReader(new InputStreamReader(in));
	   String readLine;

	   while (((readLine = br.readLine()) != null)) {
	   System.out.println(readLine);
	   }
	   return "abc";
	}
  
	@POST
	@Path("/network/{networkId}/interconnectquery")
	@Produces("application/json")
	@Consumes(MediaType.APPLICATION_JSON)
	public Response  interConnectQuery(
			@PathParam("networkId") final String networkIdStr,
			@DefaultValue("false") @QueryParam("outputCX2") boolean outputCX2,
			@DefaultValue("false") @QueryParam("preserveCoordinates") boolean preserveCoordinates,
			final SimplePathQuery queryParameters
			) throws SolrServerException, IOException, NdexException {
		
		UUID networkId = validateRequest(networkIdStr, queryParameters);
		logger.info("Interconnect Query term: " + queryParameters.getSearchString());
		logger.info("Interconnect Query edgeLimit: " + queryParameters.getEdgeLimit());

		checkNetworkIsOnDisk(networkId, outputCX2);
		Set<Long> nodeIds = queryParameters.getNodeIds() == null ?  
				findStartingNodeIds(networkIdStr, queryParameters.getSearchString()) : 
					new HashSet<>(queryParameters.getNodeIds());
		
		if ( nodeIds.isEmpty()) {
			return emptyNetwork(outputCX2);
		}
		
		PipedInputStream in = new PipedInputStream();
		 
		PipedOutputStream out;
		
 		try {
			out = new PipedOutputStream(in);
		} catch (IOException e) {
			in.close();
			throw new NdexException("IOExcetion when creating the piped output stream: "+ e.getMessage());
		}
		
		new InterConnectQueryWriterThread(out,networkId,queryParameters,nodeIds, outputCX2, preserveCoordinates).start();
		//setZipFlag();
		return Response.ok().type(MediaType.APPLICATION_JSON_TYPE).entity(in).build();
		

	}
	
	/**
	 * The answer to a query that has no starting nodes: an empty network, in the format the 
	 * caller asked for. A caller that reads CX2 can't read the CX1 one.
	 */
	private static Response emptyNetwork(boolean outputCX2) {
		return Response.ok().type(MediaType.APPLICATION_JSON_TYPE)
				.entity(outputCX2 ? EMPTY_CX2_NETWORK : CxConstants.EMPTY_NETWORK).build();
	}

	private static UUID validateRequest(String networkIdStr, SimplePathQuery queryParameters) throws BadRequestException {
		UUID networkId;
		try {
			networkId = UUID.fromString(networkIdStr);
		} catch (IllegalArgumentException e) {
			throw new BadRequestException("Invalid network id: " + networkIdStr);
		}
		if (queryParameters == null)
			throw new BadRequestException("The request has no body.");
		if (queryParameters.getNodeIds() == null && queryParameters.getSearchString() == null)
			throw new BadRequestException("The request has neither nodeIds nor a searchString.");
		return networkId;
	}

	/**
	 * A query is answered with 200 before it runs, so a network that can't be queried is 
	 * turned down here, while the status can still say so.
	 */
	private static void checkNetworkIsOnDisk(UUID networkId, boolean outputCX2) throws ObjectNotFoundException {
		if (!NetworkQueryManager.hasAspects(networkId, outputCX2))
			throw new ObjectNotFoundException("Network " + networkId + " was not found, or it has no "
					+ (outputCX2 ? "CX2" : "CX1") + " aspects.");
	}

	/**
	 * Called by the threads that write a result, when the query failed. The query has ended 
	 * the result with a failed status if that was still possible, see {@link NetworkQueryManager}. 
	 * The status has the reference that is logged here and nothing of the exception.
	 */
	private static void logQueryFailure(String queryName, UUID networkId, NetworkQueryManager query, Exception e) {
		logger.error(queryName + " query on network " + networkId + " failed. Reference: " + query.getFailureReference(), e);
	}

	private static void close(OutputStream out, UUID networkId) {
		try {
			out.flush();
			out.close();
		} catch (IOException e) {
			logger.error("Failed to close the result of the query on network " + networkId + ".", e);
		}
	}

	private Set<Long>  findStartingNodeIds (String networkIdStr, String searchString) throws SolrServerException, IOException, NdexException {
		Set<Long> nodeIds = new TreeSet<>();

		try (SingleNetworkSolrIdxManager idxr = solrIdxManagerFactory.open(networkIdStr)) {
			SolrDocumentList r = idxr.getNodeIdsByQuery(SearchUtilities.preprocessSearchTerm(searchString), 1000000);
			for (SolrDocument d : r) {
				Object f = d.getFieldValue("id");
				nodeIds.add(Long.valueOf((String) f));
			}
		}
		
		logger.info("Solr returned " + nodeIds.size() + " ids.");
		
		return nodeIds;
	}
	
	private class InterConnectQueryWriterThread extends Thread {
		private OutputStream o;
		private UUID networkId;
		private SimplePathQuery parameters;
		private Set<Long> startingNodeIds;
		private boolean outputCX2;
		private boolean preserveCoordinates;
		
		public InterConnectQueryWriterThread (OutputStream out, UUID  networkUUID, SimplePathQuery query,Set<Long> nodeIds, boolean outputCX2,
				boolean preserveNodeCoordinates ) {
			o = out;
			networkId = networkUUID;
			this.parameters = query;
			startingNodeIds = nodeIds;
			this.outputCX2 = outputCX2;
			this.preserveCoordinates = preserveNodeCoordinates;
		}
		
		@Override
		public void run() {
			NetworkQueryManager b = new NetworkQueryManager(networkId, parameters);
			try {
				if ( outputCX2)
					b.interConnectQueryCX2(o, startingNodeIds, preserveCoordinates);
				else 
				    b.interConnectQuery(o, startingNodeIds);
			} catch (IOException | NdexException | RuntimeException e) {
				logQueryFailure("Interconnect", networkId, b, e);
			} finally {
				close(o, networkId);
			}
		}
		
	}
	
		@POST
		@Path("/network/{networkId}/query")
		@Produces("application/json")
		@Consumes(MediaType.APPLICATION_JSON)
		public Response  queryNetwork(
				@PathParam("networkId") final String networkIdStr,
				@DefaultValue("false") @QueryParam("outputCX2") boolean outputCX2,
				@DefaultValue("false") @QueryParam("preserveCoordinates") boolean preserveCoordinates,
				final SimplePathQuery queryParameters
				) throws SolrServerException, IOException, NdexException {
			
			UUID networkId = validateRequest(networkIdStr, queryParameters);
			logger.info("Neighorhood Query term: " + queryParameters.getSearchString());
			logger.info("Neighorhood Query edgeLimit: " + queryParameters.getEdgeLimit());
			checkNetworkIsOnDisk(networkId, outputCX2);

			Set<Long> nodeIds = queryParameters.getNodeIds() == null ?  
					findStartingNodeIds(networkIdStr, queryParameters.getSearchString()) : 
						new HashSet<>(queryParameters.getNodeIds());
			
			if ( nodeIds.isEmpty()) {
				return emptyNetwork(outputCX2);
			}
			
			PipedInputStream in = new PipedInputStream();
			 
			PipedOutputStream out;
			
	 		try {
				out = new PipedOutputStream(in);
			} catch (IOException e) {
				in.close();
				throw new NdexException("IOExcetion when creating the piped output stream: "+ e.getMessage());
			}
			
			new CXNetworkQueryWriterThread(out,networkId,queryParameters,nodeIds, outputCX2, preserveCoordinates).start();
			//setZipFlag();
			return Response.ok().type(MediaType.APPLICATION_JSON_TYPE).entity(in).build();
			

		}
		
		private class CXNetworkQueryWriterThread extends Thread {
			private OutputStream o;
			private UUID networkId;
			private SimplePathQuery parameters;
			private Set<Long> startingNodeIds;
			private boolean outputCX2;
			private boolean preserveNodeCoordinates;
			
			public CXNetworkQueryWriterThread (OutputStream out, UUID  networkUUID, SimplePathQuery query,Set<Long> nodeIds, 
					boolean outputCX2,boolean preserveCoordinates) {
				o = out;
				networkId = networkUUID;
				this.parameters = query;
				startingNodeIds = nodeIds;
				this.outputCX2 = outputCX2;
				this.preserveNodeCoordinates = preserveCoordinates;
			}
			
			@Override
			public void run() {
				NetworkQueryManager b = new NetworkQueryManager(networkId, parameters);
				try {
					if ( outputCX2) 
						b.neighbourhoodQueryCX2(o, startingNodeIds, preserveNodeCoordinates);
					else
						b.neighbourhoodQuery(o, startingNodeIds);
				} catch (IOException | NdexException | RuntimeException e) {
					logQueryFailure("Neighborhood", networkId, b, e);
				} finally {
					close(o, networkId);
				}
			}
			
		}
		
	
  
}	