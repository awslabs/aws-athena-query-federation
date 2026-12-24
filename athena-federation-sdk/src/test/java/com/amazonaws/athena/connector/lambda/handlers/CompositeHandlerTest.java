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
import com.amazonaws.athena.connector.lambda.data.BlockUtils;
import com.amazonaws.athena.connector.lambda.data.SchemaBuilder;
import com.amazonaws.athena.connector.lambda.domain.Split;
import com.amazonaws.athena.connector.lambda.domain.TableName;
import com.amazonaws.athena.connector.lambda.domain.predicate.Constraints;
import com.amazonaws.athena.connector.lambda.domain.spill.S3SpillLocation;
import com.amazonaws.athena.connector.lambda.domain.spill.SpillLocationVerifier;
import com.amazonaws.athena.connector.lambda.exceptions.AthenaConnectorException;
import com.amazonaws.athena.connector.lambda.metadata.GetSplitsRequest;
import com.amazonaws.athena.connector.lambda.metadata.GetSplitsResponse;
import com.amazonaws.athena.connector.lambda.metadata.GetTableLayoutRequest;
import com.amazonaws.athena.connector.lambda.metadata.GetTableLayoutResponse;
import com.amazonaws.athena.connector.lambda.metadata.GetTableRequest;
import com.amazonaws.athena.connector.lambda.metadata.GetTableResponse;
import com.amazonaws.athena.connector.lambda.metadata.ListSchemasRequest;
import com.amazonaws.athena.connector.lambda.metadata.ListSchemasResponse;
import com.amazonaws.athena.connector.lambda.metadata.ListTablesRequest;
import com.amazonaws.athena.connector.lambda.metadata.ListTablesResponse;
import com.amazonaws.athena.connector.lambda.metadata.MetadataRequestType;
import com.amazonaws.athena.connector.lambda.records.ReadRecordsRequest;
import com.amazonaws.athena.connector.lambda.records.ReadRecordsResponse;
import com.amazonaws.athena.connector.lambda.request.FederationRequest;
import com.amazonaws.athena.connector.lambda.request.PingRequest;
import com.amazonaws.athena.connector.lambda.request.PingResponse;
import com.amazonaws.athena.connector.lambda.security.FederatedIdentity;
import com.amazonaws.athena.connector.lambda.security.IdentityUtil;
import com.amazonaws.athena.connector.lambda.serde.ObjectMapperFactory;
import com.amazonaws.services.lambda.runtime.Context;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.arrow.vector.types.Types;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.experimental.runners.Enclosed;
import org.junit.rules.TestName;
import org.junit.runner.RunWith;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.services.glue.model.ErrorDetails;
import software.amazon.awssdk.services.glue.model.FederationSourceErrorCode;
import software.amazon.awssdk.services.kms.model.KmsException;

import org.junit.runners.Parameterized;
import org.junit.runners.Parameterized.Parameters;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.Collections;
import java.util.Collection;
import java.util.Arrays;
import java.util.HashMap;
import java.util.UUID;

import static com.amazonaws.athena.connector.lambda.domain.predicate.Constraints.DEFAULT_NO_LIMIT;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@RunWith(Enclosed.class)
public class CompositeHandlerTest {
    private static final Logger logger = LoggerFactory.getLogger(CompositeHandlerTest.class);

    private MetadataHandler mockMetadataHandler;
    private RecordHandler mockRecordHandler;
    private UserDefinedFunctionHandler mockUserDefinedFunctionHandler;
    private CompositeHandler compositeHandler;
    private BlockAllocatorImpl allocator;
    private ObjectMapper objectMapper;
    private Schema schemaForRead;

    @Rule
    public TestName testName = new TestName();

    @Before
    public void setUp()
            throws Exception {
        logger.info("{}: enter", testName.getMethodName());

        allocator = new BlockAllocatorImpl();
        objectMapper = ObjectMapperFactory.create(allocator);
        mockMetadataHandler = mock(MetadataHandler.class);
        mockRecordHandler = mock(RecordHandler.class);
        mockUserDefinedFunctionHandler = mock(UserDefinedFunctionHandler.class);

        schemaForRead = SchemaBuilder.newBuilder()
                .addField("col1", new ArrowType.Int(32, true))
                .build();

        when(mockMetadataHandler.doGetTableLayout(nullable(BlockAllocatorImpl.class), nullable(GetTableLayoutRequest.class)))
                .thenReturn(new GetTableLayoutResponse("catalog",
                        new TableName("schema", "table"),
                        BlockUtils.newBlock(allocator, "col1", Types.MinorType.BIGINT.getType(), 1L)));

        when(mockMetadataHandler.doListTables(nullable(BlockAllocatorImpl.class), nullable(ListTablesRequest.class)))
                .thenReturn(new ListTablesResponse("catalog",
                        Collections.singletonList(new TableName("schema", "table")), null));

        when(mockMetadataHandler.doGetTable(nullable(BlockAllocatorImpl.class), nullable(GetTableRequest.class)))
                .thenReturn(new GetTableResponse("catalog",
                        new TableName("schema", "table"),
                        SchemaBuilder.newBuilder().addStringField("col1").build()));

        when(mockMetadataHandler.doListSchemaNames(nullable(BlockAllocatorImpl.class), nullable(ListSchemasRequest.class)))
                .thenReturn(new ListSchemasResponse("catalog", Collections.singleton("schema1")));

        when(mockMetadataHandler.doGetSplits(nullable(BlockAllocatorImpl.class), nullable(GetSplitsRequest.class)))
                .thenReturn(new GetSplitsResponse("catalog", Split.newBuilder(null, null).build()));

        when(mockMetadataHandler.doPing(nullable(PingRequest.class)))
                .thenReturn(new PingResponse("catalog", "queryId", "type", 23, 2));

        when(mockRecordHandler.doReadRecords(nullable(BlockAllocatorImpl.class), nullable(ReadRecordsRequest.class)))
                .thenReturn(new ReadRecordsResponse("catalog",
                        BlockUtils.newEmptyBlock(allocator, "col", new ArrowType.Int(32, true))));

        compositeHandler = new CompositeHandler(mockMetadataHandler, mockRecordHandler);
    }

    @After
    public void after() {
        allocator.close();
        logger.info("{}: exit ", testName.getMethodName());
    }

    @Test
    public void doReadRecords()
            throws Exception {
        ReadRecordsRequest req = new ReadRecordsRequest(IdentityUtil.fakeIdentity(),
                "catalog",
                "queryId-" + System.currentTimeMillis(),
                new TableName("schema", "table"),
                schemaForRead,
                Split.newBuilder(S3SpillLocation.newBuilder()
                        .withBucket("athena-virtuoso-test")
                        .withPrefix("lambda-spill")
                        .withQueryId(UUID.randomUUID().toString())
                        .withSplitId(UUID.randomUUID().toString())
                        .withIsDirectory(true)
                        .build(), null).build(),
                new Constraints(new HashMap<>(), Collections.emptyList(), Collections.emptyList(), DEFAULT_NO_LIMIT, Collections.emptyMap(), null),
                100_000_000_000L, //100GB don't expect this to spill
                100_000_000_000L
        );
        compositeHandler.handleRequest(allocator, req, new ByteArrayOutputStream(), objectMapper);
        verify(mockRecordHandler, times(1))
                .doReadRecords(nullable(BlockAllocator.class), nullable(ReadRecordsRequest.class));
    }

    @Test
    public void doListSchemaNames()
            throws Exception {
        ListSchemasRequest req = mock(ListSchemasRequest.class);
        when(req.getRequestType()).thenReturn(MetadataRequestType.LIST_SCHEMAS);
        compositeHandler.handleRequest(allocator, req, new ByteArrayOutputStream(), objectMapper);
        verify(mockMetadataHandler, times(1)).doListSchemaNames(nullable(BlockAllocatorImpl.class), nullable(ListSchemasRequest.class));
    }

    @Test
    public void doListTables()
            throws Exception {
        ListTablesRequest req = mock(ListTablesRequest.class);
        when(req.getRequestType()).thenReturn(MetadataRequestType.LIST_TABLES);
        compositeHandler.handleRequest(allocator, req, new ByteArrayOutputStream(), objectMapper);
        verify(mockMetadataHandler, times(1)).doListTables(nullable(BlockAllocatorImpl.class), nullable(ListTablesRequest.class));
    }

    @Test
    public void doGetTable()
            throws Exception {
        GetTableRequest req = mock(GetTableRequest.class);
        when(req.getRequestType()).thenReturn(MetadataRequestType.GET_TABLE);
        compositeHandler.handleRequest(allocator, req, new ByteArrayOutputStream(), objectMapper);
        verify(mockMetadataHandler, times(1)).doGetTable(nullable(BlockAllocatorImpl.class), nullable(GetTableRequest.class));
    }

    @Test
    public void doGetTableLayout()
            throws Exception {
        GetTableLayoutRequest req = mock(GetTableLayoutRequest.class);
        when(req.getRequestType()).thenReturn(MetadataRequestType.GET_TABLE_LAYOUT);
        compositeHandler.handleRequest(allocator, req, new ByteArrayOutputStream(), objectMapper);
        verify(mockMetadataHandler, times(1)).doGetTableLayout(nullable(BlockAllocatorImpl.class), nullable(GetTableLayoutRequest.class));
    }

    @Test
    public void doGetSplits()
            throws Exception {
        FederatedIdentity federatedIdentity = IdentityUtil.fakeIdentity();
        GetSplitsRequest req = mock(GetSplitsRequest.class);
        when(req.getRequestType()).thenReturn(MetadataRequestType.GET_SPLITS);
        when(req.getIdentity()).thenReturn(federatedIdentity);
        SpillLocationVerifier mockVerifier = mock(SpillLocationVerifier.class);
        doNothing().when(mockVerifier).checkBucketAuthZ(nullable(String.class));
        FieldUtils.writeField(mockMetadataHandler, "verifier", mockVerifier, true);
        compositeHandler.handleRequest(allocator, req, new ByteArrayOutputStream(), objectMapper);
        verify(mockMetadataHandler, times(1)).doGetSplits(nullable(BlockAllocatorImpl.class), nullable(GetSplitsRequest.class));
    }

    @Test
    public void doPing()
            throws Exception {
        PingRequest req = mock(PingRequest.class);
        when(req.getCatalogName()).thenReturn("catalog");
        when(req.getQueryId()).thenReturn("queryId");
        compositeHandler.handleRequest(allocator, req, new ByteArrayOutputStream(), objectMapper);
        verify(mockMetadataHandler, times(1)).doPing(nullable(PingRequest.class));
    }

    @Test
    public void handleRequestWithValidInput() throws Exception {
        String requestData = "{\n" +
                "          \"@type\": \"ListTablesRequest\",\n" +
                "          \"identity\": {\n" +
                "            \"id\": \"UNKNOWN\",\n" +
                "            \"principal\": \"UNKNOWN\",\n" +
                "            \"account\": \"12345678910\",\n" +
                "            \"arn\": \"arn:aws:iam::12345678910:user/test@test.com\",\n" +
                "            \"tags\": {},\n" +
                "            \"groups\": []\n" +
                "          },\n" +
                "          \"queryId\": \"auto-generated-by-athena\",\n" +
                "          \"catalogName\": \"testCatalog\",\n" +
                "          \"schemaName\": \"testSchema\",\n" +
                "          \"nextToken\": \"testTable\",\n" +
                "          \"pageSize\": 5\n" +
                "        }";

        InputStream inputStream = new ByteArrayInputStream(requestData.getBytes());
        OutputStream outputStream = new ByteArrayOutputStream();
        Context mockContext = mock(Context.class);

        FederatedIdentity identity = new FederatedIdentity(
                "arn:aws:iam::12345678910:user/test@test.com",
                "12345678910",
                Collections.emptyMap(),
                Collections.emptyList(),
                Collections.emptyMap()
        );
        ListTablesRequest expectedRequest = new ListTablesRequest(
                identity,
                "auto-generated-by-athena",
                "testCatalog",
                "testSchema",
                "testTable",
                5
        );

        when(mockMetadataHandler.doListTables(any(BlockAllocator.class), eq(expectedRequest)))
                .thenReturn(new ListTablesResponse(
                        "testCatalog",
                        Collections.singletonList(new TableName("testSchema", "testTable")),
                        null
                ));

        compositeHandler.handleRequest(inputStream, outputStream, mockContext);

        verify(mockMetadataHandler, times(1))
                .doListTables(any(BlockAllocator.class), eq(expectedRequest));

        String outputData = outputStream.toString();
        assertNotNull(outputData);
        assertTrue(outputData.contains("\"tables\":[{\"schemaName\":\"testSchema\",\"tableName\":\"testTable\"}]"));
    }

    @Test
    public void handleRequestWithInvalidInput() {
        String invalidRequestData = "{ \"invalid\": \"data\" }";

        InputStream inputStream = new ByteArrayInputStream(invalidRequestData.getBytes());
        OutputStream outputStream = new ByteArrayOutputStream();
        Context mockContext = mock(Context.class);

        Exception exception = assertThrows(RuntimeException.class, () ->
                compositeHandler.handleRequest(inputStream, outputStream, mockContext)
        );

        String exceptionMessage = exception.getCause() != null ? exception.getCause().getMessage() : exception.getMessage();
        assertNotNull(exceptionMessage);

        assertTrue(exceptionMessage.contains("Could not resolve subtype of"));
    }

    @Test
    public void handleRequest_withUnknownRequest_throwsInvalidInputException() {
        FederationRequest unknownRequest = new FederationRequest() {
            @Override
            public void close() {
                // no-op
            }
        };

        ByteArrayOutputStream outputStream = new ByteArrayOutputStream();

        AthenaConnectorException exception = assertThrows(AthenaConnectorException.class, () ->
                compositeHandler.handleRequest(allocator, unknownRequest, outputStream, objectMapper)
        );
        assertTrue(exception.getMessage().contains("Unknown request class"));
        assertEquals(FederationSourceErrorCode.INVALID_INPUT_EXCEPTION.toString(),
                exception.getErrorDetails().errorCode());
        assertEquals(0, outputStream.size());
    }

    @Test
    public void testHandleException_KmsException_TransformedToAthenaConnectorException() {
        KmsException kmsException = (KmsException) KmsException.builder()
                .message("KMS access denied")
                .build();

        Exception result = compositeHandler.handleException(kmsException);

        assertNotNull(result);
        assertEquals(AthenaConnectorException.class, result.getClass());
        assertEquals(FederationSourceErrorCode.INVALID_INPUT_EXCEPTION.toString(),
                ((AthenaConnectorException) result).getErrorDetails().errorCode());
    }

    @Test
    public void testHandleException_NonKmsException_NotTransformed() {
        RuntimeException runtimeException = new RuntimeException("Generic error");

        Exception result = compositeHandler.handleException(runtimeException);

        assertEquals(runtimeException, result);
    }

    /**
     * Nested so {@link Enclosed} discovers these tests. Outer-class {@code @Test} methods are not run.
     */
    public static class FindCauseTest
    {
        @Test
        public void findCause_withMatchingCauseInChain_returnsCause()
        {
            IOException root = new IOException("root");
            RuntimeException wrapped = new RuntimeException(new IllegalStateException(root));

            assertSame(root, CompositeHandler.findCause(wrapped, IOException.class));
            assertSame(wrapped, CompositeHandler.findCause(wrapped, RuntimeException.class));
            assertNull(CompositeHandler.findCause(wrapped, java.sql.SQLException.class));
            assertNull(CompositeHandler.findCause(null, IOException.class));
        }

        @Test
        public void findCause_withSelfCauseLoop_terminatesSafely()
        {
            Exception selfCause = new Exception("loop") {
                @Override
                public synchronized Throwable getCause()
                {
                    return this;
                }
            };

            assertSame(selfCause, CompositeHandler.findCause(selfCause, Exception.class));
            assertNull(CompositeHandler.findCause(selfCause, IOException.class));
        }
    }

    /**
     * Nested so {@link Enclosed} discovers these tests. Outer-class {@code @Test} methods are not run.
     */
    public static class ErrorCodeInMessageTest
    {
        private static final String INVALID_INPUT = FederationSourceErrorCode.INVALID_INPUT_EXCEPTION.toString();

        private static CompositeHandler handler(boolean appendErrorCode)
        {
            return new CompositeHandler(mock(MetadataHandler.class), mock(RecordHandler.class))
            {
                @Override
                protected boolean appendErrorCodeToMessage()
                {
                    return appendErrorCode;
                }
            };
        }

        private static AthenaConnectorException invalidInput(String message)
        {
            return new AthenaConnectorException(message, ErrorDetails.builder().errorCode(INVALID_INPUT).build());
        }

        @Test
        public void appendErrorCodeToMessage_byDefault_returnsFalse()
        {
            CompositeHandler compositeHandler = new CompositeHandler(mock(MetadataHandler.class), mock(RecordHandler.class));

            assertFalse(compositeHandler.appendErrorCodeToMessage());
        }

        @Test
        public void handleRequest_whenNotOptedIn_throwsOriginalMessage()
        {
            AthenaConnectorException e = assertThrows(AthenaConnectorException.class, () ->
                    handler(false).handleRequest(null, mock(FederationRequest.class), new ByteArrayOutputStream(), null));

            assertTrue(e.getMessage().startsWith("Unknown request class"));
            assertFalse(e.getMessage().endsWith("[" + INVALID_INPUT + "]"));
            assertNull(e.getCause());
        }

        @Test
        public void handleRequest_whenOptedIn_appendsErrorCodeAndKeepsOriginalAsCause()
        {
            AthenaConnectorException e = assertThrows(AthenaConnectorException.class, () ->
                    handler(true).handleRequest(null, mock(FederationRequest.class), new ByteArrayOutputStream(), null));

            assertTrue(e.getMessage().startsWith("Unknown request class"));
            assertTrue(e.getMessage().endsWith(" [" + INVALID_INPUT + "]"));
            assertEquals(INVALID_INPUT, e.getErrorDetails().errorCode());
            assertTrue(e.getCause() instanceof AthenaConnectorException);
            assertFalse(e.getCause().getMessage().endsWith("[" + INVALID_INPUT + "]"));
        }

        @Test
        public void withErrorCodeInMessage_withErrorCode_appendsErrorCodeAndKeepsCause()
        {
            AthenaConnectorException original = invalidInput("bad input");

            Exception result = CompositeHandler.withErrorCodeInMessage(original);

            assertTrue(result instanceof AthenaConnectorException);
            assertEquals("bad input [" + INVALID_INPUT + "]", result.getMessage());
            assertSame(original, result.getCause());
            assertSame(original.getErrorDetails(), ((AthenaConnectorException) result).getErrorDetails());
            assertNull(((AthenaConnectorException) result).getResponse());
        }

        @Test
        public void withErrorCodeInMessage_withResponse_keepsResponse()
        {
            Object response = "response";
            AthenaConnectorException original = new AthenaConnectorException(response, "bad input",
                    ErrorDetails.builder().errorCode(INVALID_INPUT).build());

            Exception result = CompositeHandler.withErrorCodeInMessage(original);

            assertEquals("bad input [" + INVALID_INPUT + "]", result.getMessage());
            assertSame(response, ((AthenaConnectorException) result).getResponse());
        }

        @Test
        public void withErrorCodeInMessage_whenAlreadySuffixed_returnsSameInstance()
        {
            AthenaConnectorException alreadySuffixed = invalidInput("bad input [" + INVALID_INPUT + "]");

            assertSame(alreadySuffixed, CompositeHandler.withErrorCodeInMessage(alreadySuffixed));
        }

        @Test
        public void withErrorCodeInMessage_withoutErrorCode_returnsSameInstance()
        {
            AthenaConnectorException noCode = new AthenaConnectorException("no code",
                    ErrorDetails.builder().errorMessage("no code").build());

            assertSame(noCode, CompositeHandler.withErrorCodeInMessage(noCode));
        }

        @Test
        public void withErrorCodeInMessage_withNonAthenaConnectorException_returnsSameInstance()
        {
            RuntimeException other = new RuntimeException("other");

            assertSame(other, CompositeHandler.withErrorCodeInMessage(other));
            assertNull(CompositeHandler.withErrorCodeInMessage(null));
        }

        @Test
        public void withErrorCodeInMessage_withSubclass_returnsSameInstance()
        {
            AthenaConnectorException subclass = new AthenaConnectorException("subclass",
                    ErrorDetails.builder().errorCode(INVALID_INPUT).build()) {};

            assertSame(subclass, CompositeHandler.withErrorCodeInMessage(subclass));
        }
    }

    /**
     * Parameterized test for mapHTTPErrorCode with various HTTP error codes
     */
    @RunWith(Parameterized.class)
    public static class MapHTTPErrorCodeTest {

        @Parameters(name = "HTTP {0} should map to {1}")
        public static Collection<Object[]> data() {
            return Arrays.asList(new Object[][] {
                { 400, FederationSourceErrorCode.INVALID_INPUT_EXCEPTION },
                { 401, FederationSourceErrorCode.INVALID_CREDENTIALS_EXCEPTION },
                { 403, FederationSourceErrorCode.ACCESS_DENIED_EXCEPTION },
                { 404, FederationSourceErrorCode.ENTITY_NOT_FOUND_EXCEPTION },
                { 408, FederationSourceErrorCode.OPERATION_TIMEOUT_EXCEPTION },
                { 409, FederationSourceErrorCode.INVALID_INPUT_EXCEPTION },
                { 429, FederationSourceErrorCode.THROTTLING_EXCEPTION },
                { 500, FederationSourceErrorCode.INTERNAL_SERVICE_EXCEPTION },
                { 501, FederationSourceErrorCode.OPERATION_NOT_SUPPORTED_EXCEPTION },
                { 502, FederationSourceErrorCode.INTERNAL_SERVICE_EXCEPTION },
                { 503, FederationSourceErrorCode.INTERNAL_SERVICE_EXCEPTION },
                { 504, FederationSourceErrorCode.OPERATION_TIMEOUT_EXCEPTION },
                { 0, FederationSourceErrorCode.INVALID_INPUT_EXCEPTION },
                { 999, FederationSourceErrorCode.INVALID_INPUT_EXCEPTION }
            });
        }

        private final int httpCode;
        private final FederationSourceErrorCode expectedErrorCode;

        public MapHTTPErrorCodeTest(int httpCode, FederationSourceErrorCode expectedErrorCode) {
            this.httpCode = httpCode;
            this.expectedErrorCode = expectedErrorCode;
        }

        @Test
        public void testMapHTTPErrorCodeMapping() {
            assertEquals(expectedErrorCode, CompositeHandler.mapHTTPErrorCode(httpCode));
        }
    }
}
