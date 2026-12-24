package org.ndexbio;

import java.io.PrintStream;

import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.ee10.servlet.DefaultServlet;
import jakarta.ws.rs.core.Application;
import org.eclipse.jetty.ee10.servlet.ServletContextHandler;
import org.eclipse.jetty.ee10.servlet.ServletHolder;
import org.eclipse.jetty.util.RolloverFileOutputStream;
import org.jboss.resteasy.plugins.server.servlet.HttpServletDispatcher;
import org.slf4j.Logger;

import ch.qos.logback.classic.Level;

/**
 *
 */
public class App 
{
	

	 static final String APPLICATION_PATH = "/query";
	 static final String CONTEXT_ROOT = "/";
	  
	  public App() {}

	  public static void main( String[] args ) throws Exception
	  {
	    // run() sends System.err to the log file, so keep the console to report a failed start on.
	    final PrintStream console = System.err;
	    try
	    {
	      run();
	    }
	    catch (Throwable t)
	    {
	      t.printStackTrace();
	      if (System.err != console) {
	        console.println("The query service failed to start: " + t);
	        console.println("The stack trace is in the logs directory.");
	      }
	      // Without this the process ends with exit code 0, or does not end at all if a thread
	      // is still running, and whatever started the service cannot tell that it is not up.
	      System.exit(1);
	    }
	  }
	  
	  public static void run() throws Exception
	  {
		System.out.println("You can use -Dndex.queryport=8284 and -Dndex.fileRepoPrefix=/opt/ndex/data/ to set runtime parameters.");
		ch.qos.logback.classic.Logger rootLog = 
        		(ch.qos.logback.classic.Logger) org.slf4j.LoggerFactory.getLogger(Logger.ROOT_LOGGER_NAME);
		rootLog.setLevel(Level.INFO);
		
		//We are configuring a RolloverFileOutputStream with file name pattern  and appending property
		RolloverFileOutputStream os = new RolloverFileOutputStream("logs/queries_yyyy_mm_dd.log", true);
		
		//We are creating a print stream based on our RolloverFileOutputStream
		PrintStream logStream = new PrintStream(os);

		//We are redirecting system out and system error to our print stream.
		System.setOut(logStream);
		System.setErr(logStream);	  		
		
		
		String portStr = System.getProperty("ndex.queryport", "8284")  ;
		String serverFileRepoPrefix = System.getProperty("ndex.fileRepoPrefix", "/opt/ndex/data/");
	    final int port = Integer.valueOf(portStr);
	    NetworkQueryManager.setDataFilePathPrefix(serverFileRepoPrefix);
	    final Server server = createServer(port);
	    
	    rootLog.info("Server started on port " + portStr  + ", with network data repo at " + serverFileRepoPrefix);

	    server.start();

	    System.out.println("Server started on port " + port + ", with network data repo at " + serverFileRepoPrefix);
	    server.join();
	    
	  } 

	  /**
	   * Creates the Jetty server that serves the REST endpoints under {@value #APPLICATION_PATH}. 
	   * The server is not started, and neither logging nor the network data path are configured here.
	   * @param port the port to listen on, or 0 to let the system pick a free port. The port picked
	   *        is available from the server's connector once the server is started.
	   * @return the server, ready to be started.
	   */
	  public static Server createServer(int port) {
		return createServer(port, NeighborhoodQueryApplication.class);
	  }

	  /**
	   * Creates the server for a given JAX-RS application, so that tests can replace the parts 
	   * of the service that depend on external services.
	   * @param port the port to listen on, or 0 to let the system pick a free port.
	   * @param applicationClass the application to deploy. RESTEasy creates it using its no argument constructor.
	   * @return the server, ready to be started.
	   */
	  static Server createServer(int port, Class<? extends Application> applicationClass) {
	    final Server server = new Server(port);

	    // Setup the basic Application "context" at "/".
	    // This is also known as the handler tree (in Jetty speak).
	    final ServletContextHandler context = new ServletContextHandler(CONTEXT_ROOT);

	    // Setup RESTEasy's HttpServletDispatcher at "/query/*".
	    final ServletHolder restEasyServlet = new ServletHolder(
	      new HttpServletDispatcher());
	    restEasyServlet.setInitParameter("resteasy.servlet.mapping.prefix",
	      APPLICATION_PATH);
	    restEasyServlet.setInitParameter("jakarta.ws.rs.Application",
	      applicationClass.getName());
	    context.addServlet(restEasyServlet, APPLICATION_PATH + "/*");

	    // Setup the DefaultServlet at "/".
	    final ServletHolder defaultServlet = new ServletHolder(
	      new DefaultServlet());
	    context.addServlet(defaultServlet, CONTEXT_ROOT);
		server.setHandler(context);
		return server;
	  }
}
