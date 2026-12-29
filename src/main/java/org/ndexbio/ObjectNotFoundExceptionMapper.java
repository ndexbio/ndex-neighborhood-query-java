package org.ndexbio;

import org.ndexbio.model.exceptions.ObjectNotFoundException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.Response.Status;
import jakarta.ws.rs.ext.ExceptionMapper;

/**
 * Reports a network that is not in the data directory as 404 with an NDEx error object.
 */
public class ObjectNotFoundExceptionMapper implements ExceptionMapper<ObjectNotFoundException> {

	static Logger logger = LoggerFactory.getLogger(ObjectNotFoundExceptionMapper.class);

    @Override
    public Response toResponse(ObjectNotFoundException exception)
    {
    	MDC.put("error", exception.getMessage());
    	logger.warn(exception.getMessage());
    	exception.getNDExError().setStackTrace(null);
        return Response
            .status(Status.NOT_FOUND)
            .entity(exception.getNdexExceptionInJason())
            .type("application/json")
            .build();
    }
}
