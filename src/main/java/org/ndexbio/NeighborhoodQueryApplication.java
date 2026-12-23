package org.ndexbio;

import java.util.HashSet;
import java.util.Set;

import jakarta.ws.rs.core.Application;

public class NeighborhoodQueryApplication extends Application {

    	 private final Set<Object> _providers = new HashSet<>();

	  public NeighborhoodQueryApplication() {
		  this(new MessageResource());
	  }

	  /**
	   * @param messageResource the resource that serves the endpoints. Tests pass one 
	   *        that does not need a running Solr server.
	   */
	  protected NeighborhoodQueryApplication(MessageResource messageResource) {
		  _providers.add(messageResource);
		 
	        _providers.add(new DefaultExceptionMapper());
	        _providers.add(new BadRequestExceptionMapper());
	        _providers.add(new ObjectNotFoundExceptionMapper());

	  }

	  @Override
	  public Set<Object> getSingletons() {
	 //   HashSet<Object> set = new HashSet<>();
	 //   set.add(new MessageResource());
	    return _providers;
	  }
}