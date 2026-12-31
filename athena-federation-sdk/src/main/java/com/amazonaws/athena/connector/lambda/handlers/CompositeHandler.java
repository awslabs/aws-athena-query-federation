package com.amazonaws.athena.connector.lambda.handlers;

/*-
 * #%L
 * Amazon Athena Query Federation SDK
 * %%
 * Copyright (C) 2019 Amazon Web Services
 * %%
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 * #L%
 */

import com.amazonaws.athena.connector.lambda.data.BlockAllocator;
import com.amazonaws.athena.connector.lambda.data.BlockAllocatorImpl;
import com.amazonaws.athena.connector.lambda.exceptions.AthenaConnectorException;
import com.amazonaws.athena.connector.lambda.metadata.MetadataRequest;
import com.amazonaws.athena.connector.lambda.records.RecordRequest;
import com.amazonaws.athena.connector.lambda.request.FederationRequest;
import com.amazonaws.athena.connector.lambda.request.FederationResponse;
import com.amazonaws.athena.connector.lambda.request.PingRequest;
import com.amazonaws.athena.connector.lambda.request.PingResponse;
import com.amazonaws.athena.connector.lambda.serde.VersionedObjectMapperFactory;
import com.amazonaws.athena.connector.lambda.udf.UserDefinedFunctionRequest;
import com.amazonaws.services.lambda.runtime.Context;
import com.amazonaws.services.lambda.runtime.RequestStreamHandler;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.services.glue.model.ErrorDetails;
import software.amazon.awssdk.services.glue.model.FederationSourceErrorCode;
import software.amazon.awssdk.services.kms.model.KmsException;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;

/**
 * This class allows you to have a single Lambda function be responsible for both metadata and data operations by
 * composing a MetadataHandler with a RecordHandler and muxing requests to the appropriate class. You might choose
 * to use this CompositeHandler to run a single lambda function for the following reasons:
 * 1. Can be simpler to deploy and manage a single vs multiple Lambda functions
 * 2. You don't need to independently control the cost or performance of metadata vs. data operations.
 *
 * @see RequestStreamHandler
 */
public class CompositeHandler
        implements RequestStreamHandler
{
    private static final Logger logger = LoggerFactory.getLogger(CompositeHandler.class);
    //The MetadataHandler to delegate metadata operations to.
    private final MetadataHandler metadataHandler;
    //The RecordHandler to delegate data operations to.
    private final RecordHandler recordHandler;
    //(Optional) The UserDefinedFunctionHandler to delegate UDF operations to.
    private final UserDefinedFunctionHandler udfhandler;

    /**
     * Basic constructor that composes a MetadataHandler with a RecordHandler.
     *
     * @param metadataHandler The MetadataHandler to delegate metadata operations to.
     * @param recordHandler The RecordHandler to delegate data operations to.
     */
    public CompositeHandler(MetadataHandler metadataHandler, RecordHandler recordHandler)
    {
        this.metadataHandler = metadataHandler;
        this.recordHandler = recordHandler;
        this.udfhandler = null;
    }

    /**
     * Basic constructor that composes a MetadataHandler, RecordHandler, and a UserDefinedFunctionHandler
     *
     * @param metadataHandler The MetadataHandler to delegate metadata operations to.
     * @param recordHandler The RecordHandler to delegate data operations to.
     * @param udfhandler The UserDefinedFunctionHandler to delegate UDF operations to.
     */
    public CompositeHandler(MetadataHandler metadataHandler, RecordHandler recordHandler, UserDefinedFunctionHandler udfhandler)
    {
        this.metadataHandler = metadataHandler;
        this.recordHandler = recordHandler;
        this.udfhandler = udfhandler;
    }

    /**
     * Required by Lambda's RequestStreamHandler interface. In our case we use this method to handle some
     * basic resource lifecycle tasks for the request, namely the BlockAllocator and the request object itself.
     */
    public final void handleRequest(InputStream inputStream, OutputStream outputStream, final Context context)
            throws IOException
    {
        try (BlockAllocatorImpl allocator = new BlockAllocatorImpl()) {
            int resolvedSerDeVersion = SerDeVersion.SERDE_VERSION;
            byte[] allInputBytes = com.google.common.io.ByteStreams.toByteArray(inputStream);
            FederationRequest rawReq = null;
            ObjectMapper objectMapper = null;
            while (resolvedSerDeVersion >= 1) {
                try {
                    objectMapper = VersionedObjectMapperFactory.create(allocator, resolvedSerDeVersion);
                    rawReq = objectMapper.readValue(allInputBytes, FederationRequest.class);
                    break;
                }
                catch (IllegalStateException e) { // if client has not upgraded to our latest, fallback to lower version
                    logger.debug("Client's SerDe mis-matched with connector version:, attempt with lower version: '{}'", --resolvedSerDeVersion);
                }
            }

            if (rawReq == null || objectMapper == null) {
                throw new AthenaConnectorException(String.format("FederationRequest/ObjectMapper is null with SerDeVersion: '%d'", resolvedSerDeVersion), ErrorDetails.builder().errorCode(FederationSourceErrorCode.INVALID_INPUT_EXCEPTION.toString()).build());
            }

            logger.info("Parsing request with resolvedSerDeVersion: '{}', connector SerDeVersion: '{}'", resolvedSerDeVersion, SerDeVersion.SERDE_VERSION);

            if (rawReq instanceof MetadataRequest) {
                ((MetadataRequest) rawReq).setContext(context);
            }
            handleRequest(allocator, rawReq, outputStream, objectMapper);
            rawReq.close();
        }
        catch (Exception ex) {
            logger.warn("handleRequest: Completed with an exception.", ex);
            throw (ex instanceof RuntimeException) ? (RuntimeException) ex : new RuntimeException(ex);
        }
    }

    /**
     * Handles routing the request to the appropriate Handler, either MetadataHandler or RecordHandler.
     *
     * @param allocator The BlockAllocator to use for Apache Arrow Resources.
     * @param rawReq The request object itself.
     * @param outputStream The OutputStream to which all responses should be written.
     * @param objectMapper The ObjectMapper that can be used for serializing responses.
     * @throws Exception
     * @note that PingRequests are routed to the MetadataHandler even though both MetadataHandler and RecordHandler
     * implemented PingRequest handling.
     */
    public final void handleRequest(BlockAllocator allocator, FederationRequest rawReq, OutputStream outputStream, ObjectMapper objectMapper)
            throws Exception
    {
        try {
            if (rawReq instanceof PingRequest) {
                try (PingResponse response = metadataHandler.doPing((PingRequest) rawReq)) {
                    assertNotNull(response);
                    objectMapper.writeValue(outputStream, response);
                }
                return;
            }

            if (rawReq instanceof MetadataRequest) {
                metadataHandler.doHandleRequest(allocator, objectMapper, (MetadataRequest) rawReq, outputStream);
            }
            else if (rawReq instanceof RecordRequest) {
                recordHandler.doHandleRequest(allocator, objectMapper, (RecordRequest) rawReq, outputStream);
            }
            else if (udfhandler != null && rawReq instanceof UserDefinedFunctionRequest) {
                udfhandler.doHandleRequest(allocator, objectMapper, (UserDefinedFunctionRequest) rawReq, outputStream);
            }
            else {
                throw new AthenaConnectorException("Unknown request class " + rawReq.getClass(), ErrorDetails.builder().errorCode(FederationSourceErrorCode.INVALID_INPUT_EXCEPTION.toString()).build());
            }
        }
        catch (Exception ex) {
            Exception handled = handleException(ex);
            throw appendErrorCodeToMessage() ? withErrorCodeInMessage(handled) : handled;
        }
    }

    /**
     * Helper used to assert that the response generated by the handler is not null.
     */
    private void assertNotNull(FederationResponse response)
    {
        if (response == null) {
            throw new AthenaConnectorException("Response was null", ErrorDetails.builder().errorCode(FederationSourceErrorCode.INVALID_RESPONSE_EXCEPTION.toString()).build());
        }
    }

    public Exception handleException(Exception e)
    {
        if (e instanceof KmsException) {
            return new AthenaConnectorException(e.getMessage(),
                    ErrorDetails.builder().errorCode(FederationSourceErrorCode.INVALID_INPUT_EXCEPTION.toString()).build());
        }
        return e;
    }

    /**
     * Whether the exception thrown to Lambda should carry its error code in the message. The Lambda error payload
     * that Athena receives contains only the exception message, not {@link ErrorDetails}. Disabled by default so
     * connectors that have not opted in keep their existing error text.
     *
     * @return true to append the error code to the message of the exception thrown to Lambda
     */
    protected boolean appendErrorCodeToMessage()
    {
        return false;
    }

    /**
     * Returns an {@link AthenaConnectorException} whose message ends with {@code " [<errorCode>]"}, with {@code e} as
     * its cause. Returns {@code e} unchanged if it is not exactly an {@link AthenaConnectorException} (subclasses keep
     * their type), has no error code, or its message already ends with the error code.
     *
     * @param e the exception to be thrown to Lambda
     * @return the exception with the error code in its message, or {@code e} unchanged
     */
    public static Exception withErrorCodeInMessage(Exception e)
    {
        if (e == null || e.getClass() != AthenaConnectorException.class) {
            return e;
        }
        AthenaConnectorException ace = (AthenaConnectorException) e;
        ErrorDetails details = ace.getErrorDetails();
        if (details == null || details.errorCode() == null) {
            return e;
        }
        String suffix = " [" + details.errorCode() + "]";
        String message = ace.getMessage() != null ? ace.getMessage() : "";
        if (message.endsWith(suffix)) {
            return e;
        }
        return ace.getResponse() != null
                ? new AthenaConnectorException(ace.getResponse(), message + suffix, ace, details)
                : new AthenaConnectorException(message + suffix, ace, details);
    }

    /**
     * Walks the cause chain of {@code throwable} and returns the first cause that is an instance of {@code type}.
     * Returns {@code null} if no matching cause is found. Self-referential cause loops are terminated safely.
     *
     * @param throwable the throwable whose cause chain to search
     * @param type the type of cause to find
     * @param <T> the expected throwable type
     * @return the first matching cause, or {@code null} if none is found
     */
    public static <T extends Throwable> T findCause(Throwable throwable, Class<T> type)
    {
        Throwable current = throwable;
        while (current != null) {
            if (type.isInstance(current)) {
                return type.cast(current);
            }
            if (current.getCause() == current) {
                break;
            }
            current = current.getCause();
        }
        return null;
    }

    /**
     * Maps HTTP error codes to appropriate FederationSourceErrorCode.
     *
     * @param errorCode HTTP status code
     * @return Appropriate FederationSourceErrorCode
     */
    public static FederationSourceErrorCode mapHTTPErrorCode(int errorCode)
    {
        switch (errorCode) {
            case 400:
                // Bad Request - invalid query syntax, invalid schema, etc.
                return FederationSourceErrorCode.INVALID_INPUT_EXCEPTION;

            case 401:
                // Unauthorized - authentication failed
                return FederationSourceErrorCode.INVALID_CREDENTIALS_EXCEPTION;

            case 403:
                // Forbidden - permission denied
                return FederationSourceErrorCode.ACCESS_DENIED_EXCEPTION;

            case 404:
                // Not Found - dataset, table, or project doesn't exist
                return FederationSourceErrorCode.ENTITY_NOT_FOUND_EXCEPTION;

            case 408:
            case 504:
                // Request Timeout or Gateway Timeout
                return FederationSourceErrorCode.OPERATION_TIMEOUT_EXCEPTION;

            case 409:
                // Conflict - resource already exists or operation conflict
                return FederationSourceErrorCode.INVALID_INPUT_EXCEPTION;

            case 429:
                // Too Many Requests - rate limiting
                return FederationSourceErrorCode.THROTTLING_EXCEPTION;

            case 500:
            case 502:
            case 503:
                // Internal Server Error, Bad Gateway, Service Unavailable
                return FederationSourceErrorCode.INTERNAL_SERVICE_EXCEPTION;

            case 501:
                // Not Implemented - operation not supported
                return FederationSourceErrorCode.OPERATION_NOT_SUPPORTED_EXCEPTION;

            default:
                // Default to invalid input for unknown error codes
                logger.warn("Unknown error code: {}", errorCode);
                return FederationSourceErrorCode.INVALID_INPUT_EXCEPTION;
        }
    }
}
