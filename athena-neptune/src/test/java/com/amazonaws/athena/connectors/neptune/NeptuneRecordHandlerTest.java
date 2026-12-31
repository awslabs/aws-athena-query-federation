/*-
 * #%L
 * athena-neptune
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
package com.amazonaws.athena.connectors.neptune;

import static com.amazonaws.athena.connector.lambda.domain.predicate.Constraints.DEFAULT_NO_LIMIT;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.amazonaws.athena.connector.lambda.data.Block;
import com.amazonaws.athena.connector.lambda.data.BlockAllocatorImpl;
import com.amazonaws.athena.connector.lambda.data.BlockUtils;
import com.amazonaws.athena.connector.lambda.data.S3BlockSpillReader;
import com.amazonaws.athena.connector.lambda.data.SchemaBuilder;
import com.amazonaws.athena.connector.lambda.domain.Split;
import com.amazonaws.athena.connector.lambda.domain.TableName;
import com.amazonaws.athena.connector.lambda.exceptions.AthenaConnectorException;
import com.amazonaws.athena.connector.lambda.domain.predicate.Constraints;
import com.amazonaws.athena.connector.lambda.domain.predicate.EquatableValueSet;
import com.amazonaws.athena.connector.lambda.domain.predicate.Range;
import com.amazonaws.athena.connector.lambda.domain.predicate.SortedRangeSet;
import com.amazonaws.athena.connector.lambda.domain.predicate.ValueSet;
import com.amazonaws.athena.connector.lambda.domain.spill.S3SpillLocation;
import com.amazonaws.athena.connector.lambda.domain.spill.SpillLocation;
import com.amazonaws.athena.connector.lambda.records.ReadRecordsRequest;
import com.amazonaws.athena.connector.lambda.records.ReadRecordsResponse;
import com.amazonaws.athena.connector.lambda.records.RecordResponse;
import com.amazonaws.athena.connector.lambda.records.RemoteReadRecordsResponse;
import com.amazonaws.athena.connector.lambda.security.EncryptionKeyFactory;
import com.amazonaws.athena.connector.lambda.security.LocalKeyFactory;
import com.google.common.collect.ImmutableMap;
import com.google.common.io.ByteStreams;
import org.apache.arrow.vector.types.Types;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.tinkerpop.gremlin.driver.Client;
import org.apache.tinkerpop.gremlin.driver.Result;
import org.apache.tinkerpop.gremlin.driver.ResultSet;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversal;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.structure.Edge;
import org.apache.tinkerpop.gremlin.structure.T;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.apache.tinkerpop.gremlin.structure.VertexProperty.Cardinality;
import org.apache.tinkerpop.gremlin.tinkergraph.structure.TinkerGraph;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TestName;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.invocation.InvocationOnMock;
import org.mockito.junit.MockitoJUnitRunner;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.services.athena.AthenaClient;
import software.amazon.awssdk.services.glue.GlueClient;
import software.amazon.awssdk.services.glue.model.EntityNotFoundException;
import software.amazon.awssdk.services.glue.model.FederationSourceErrorCode;
import software.amazon.awssdk.services.glue.model.GetTableRequest;
import software.amazon.awssdk.services.glue.model.GetTableResponse;
import software.amazon.awssdk.services.glue.model.Table;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.secretsmanager.SecretsManagerClient;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

@RunWith(MockitoJUnitRunner.class)
public class NeptuneRecordHandlerTest extends TestBase {
        private static final Logger logger = LoggerFactory.getLogger(NeptuneRecordHandlerTest.class);

        private NeptuneRecordHandler handler;
        private BlockAllocatorImpl allocator;
        private Schema schemaPGVertexForRead;
        private Schema schemaPGEdgeForRead;
        private Schema schemaPGQueryForRead;
        private S3Client amazonS3;
        private SecretsManagerClient awsSecretsManager;
        private AthenaClient athena;
        private S3BlockSpillReader spillReader;
        private EncryptionKeyFactory keyFactory = new LocalKeyFactory();
        private List<ByteHolder> mockS3Storage = new ArrayList<>();
        public CompletableFuture<List<Result>> results;

        @Mock
        private NeptuneConnection neptuneConnection;

        @Mock
        private GlueClient glue;

        @Rule
        public TestName testName = new TestName();

        @After
        public void after() {
                allocator.close();
                logger.info("{}: exit ", testName.getMethodName());
        }

        @Before
        public void setUp() {
                logger.info("{}: enter", testName.getMethodName());

                schemaPGVertexForRead = SchemaBuilder
                                .newBuilder()
                                .addMetadata("componenttype", "vertex")
                                .addStringField("id")
                                .addIntField("property1")
                                .addStringField("property2")
                                .addFloat8Field("property3")
                                .addBitField("property4")
                                .addBigIntField("property5")
                                .addFloat4Field("property6")
                                .addDateMilliField("property7")
                                .addStringField("property8")
                                .build();
                                
                schemaPGEdgeForRead = SchemaBuilder
                                .newBuilder()
                                .addMetadata("componenttype", "edge")
                                .addStringField("in")
                                .addStringField("out")
                                .addStringField("id")
                                .addIntField("property1")
                                .addStringField("property2")
                                .addFloat8Field("property3")
                                .addBitField("property4")
                                .addBigIntField("property5")
                                .addFloat4Field("property6")
                                .addDateMilliField("property7")
                                .build();
                
                schemaPGQueryForRead = SchemaBuilder
                                .newBuilder()
                                .addMetadata("componenttype", "query")
                                .addMetadata("query", "g.V().hasLabel('default').valueMap()")
                                .addIntField("property1")
                                .addStringField("property2")
                                .addFloat8Field("property3")
                                .addBitField("property4")
                                .addBigIntField("property5")
                                .addFloat4Field("property6")
                                .addDateMilliField("property7")
                                .build();

                allocator = new BlockAllocatorImpl();
                amazonS3 = mock(S3Client.class);
                awsSecretsManager = mock(SecretsManagerClient.class);
                athena = mock(AthenaClient.class);

                when(amazonS3.putObject(any(PutObjectRequest.class), any(RequestBody.class)))
                                .thenAnswer((InvocationOnMock invocationOnMock) -> {
                                        InputStream inputStream = ((RequestBody) invocationOnMock.getArguments()[1]).contentStreamProvider().newStream();
                                        ByteHolder byteHolder = new ByteHolder();
                                        byteHolder.setBytes(ByteStreams.toByteArray(inputStream));
                                        synchronized (mockS3Storage) {
                                                mockS3Storage.add(byteHolder);
                                                logger.info("puObject: total size " + mockS3Storage.size());
                                        }
                                        return PutObjectResponse.builder().build();
                                });

                when(amazonS3.getObject(any(GetObjectRequest.class)))
                                .thenAnswer((InvocationOnMock invocationOnMock) -> {
                                        ByteHolder byteHolder;
                                        synchronized (mockS3Storage) {
                                                byteHolder = mockS3Storage.get(0);
                                                mockS3Storage.remove(0);
                                                logger.info("getObject: total size " + mockS3Storage.size());
                                        }
                                        return new ResponseInputStream<>(GetObjectResponse.builder().build(), new ByteArrayInputStream(byteHolder.getBytes()));
                                });

                handler = new NeptuneRecordHandler(amazonS3, awsSecretsManager, athena, neptuneConnection, glue,
                                ImmutableMap.of("glue_database_name", DEFAULT_SCHEMA));
                spillReader = new S3BlockSpillReader(amazonS3, allocator);
        }

        /**
         * Create Mock Graph for testing
         */
        private void buildGraphTraversal() {

                GraphTraversalSource graphTraversalSource = mock(GraphTraversalSource.class);
                Client client = mock(Client.class);

                when(neptuneConnection.getNeptuneClientConnection()).thenReturn(client);
                when(neptuneConnection.getTraversalSource(nullable(Client.class))).thenReturn(graphTraversalSource);

                // Build Tinker Pop Graph
                TinkerGraph tinkerGraph = TinkerGraph.open();
                // Create new Vertex objects to add to traversal for mock
                Vertex vertex1 = tinkerGraph.addVertex(T.id, "vertex1", T.label, "default");
                vertex1.property("property1", 10);
                vertex1.property("property2", "string1");
                vertex1.property("property3", 12.4);
                vertex1.property("property4", true);
                vertex1.property("property5", 12379878123l);
                vertex1.property("property6", 15.45);
                vertex1.property("property7", (new Date()));
                vertex1.property("Property8", "string8");

                Vertex vertex2 = tinkerGraph.addVertex(T.id, "vertex2", T.label, "default");
                vertex2.property("property1", 5);
                vertex2.property("property2", "string2");
                vertex2.property("property3", 20.4);
                vertex2.property("property4", true);
                vertex2.property("property5", 12379878123l);
                vertex2.property("property6", 13.4523);
                vertex2.property("property7", (new Date()));

                Vertex vertex3 = tinkerGraph.addVertex(T.id, "vertex3", T.label, "default");
                vertex3.property("property1", 9);
                vertex3.property("property2", "string3");
                vertex3.property("property3", 15.4);
                vertex3.property("property4", true);
                vertex3.property("property5", 12379878123l);
                vertex3.property("property6", 13.4523);
                vertex3.property("property7", (new Date()));

                //add vertex with missing property values to check for nulls
                tinkerGraph.addVertex(T.label, "default");

                //add vertex to check for conversion from int to float,double.
                Vertex vertex4 = tinkerGraph.addVertex(T.label, "default");
                vertex4.property("property3", 15);
                vertex4.property("property6", 13);

                GraphTraversal<Vertex, Vertex> vertextTraversal = (GraphTraversal<Vertex, Vertex>) tinkerGraph.traversal().V();
                when(graphTraversalSource.V()).thenReturn(vertextTraversal);

                //add edge from vertex1 to vertex2
                tinkerGraph.traversal().addE("default").from(vertex1).to(vertex2).property(T.id, "vertex1-vertex2").next();

                //add edge from vertex1 to vertex2 with attributes
                tinkerGraph.traversal().addE("default").from(vertex2).to(vertex3).property(T.id, "vertex2-vertex3").property(Cardinality.single, "property1", 21).next();

                GraphTraversal<Edge, Edge>  edgeTraversal = (GraphTraversal<Edge, Edge>) tinkerGraph.traversal().E();
        }

        @Test
        public void doReadRecordsSpill() throws Exception {
                S3SpillLocation splitLoc = S3SpillLocation.newBuilder().withBucket(UUID.randomUUID().toString())
                                .withSplitId(UUID.randomUUID().toString()).withQueryId(UUID.randomUUID().toString())
                                .withIsDirectory(true).build();

                allocator = new BlockAllocatorImpl();

                // Greater Than filter
                HashMap<String, ValueSet> constraintsMap = new HashMap<>();
                constraintsMap.put("property1",
                                SortedRangeSet.of(Range.greaterThan(allocator, Types.MinorType.INT.getType(), 9)));

                buildGraphTraversal();
                mockGlueTable(ImmutableMap.of("componenttype", "vertex"));

                ReadRecordsRequest request = new ReadRecordsRequest(IDENTITY, DEFAULT_CATALOG, QUERY_ID, TABLE_NAME,
                schemaPGVertexForRead, Split.newBuilder(splitLoc, keyFactory.create()).build(),
                                new Constraints(constraintsMap, Collections.emptyList(), Collections.emptyList(), DEFAULT_NO_LIMIT, Collections.emptyMap(), null), 1_500_000L, // ~1.5MB so we should see some spill
                                0L);

                RecordResponse rawResponse = handler.doReadRecords(allocator, request);
                assertTrue(rawResponse instanceof RemoteReadRecordsResponse);

                try (RemoteReadRecordsResponse response = (RemoteReadRecordsResponse) rawResponse) {
                        logger.info("doReadRecordsSpill: remoteBlocks[{}]", response.getRemoteBlocks().size());

                        assertTrue(response.getNumberBlocks() == 1);

                        int blockNum = 0;
                        for (SpillLocation next : response.getRemoteBlocks()) {
                                S3SpillLocation spillLocation = (S3SpillLocation) next;
                                try (Block block = spillReader.read(spillLocation, response.getEncryptionKey(),
                                                response.getSchema())) {
                                        logger.info("doReadRecordsSpill: blockNum[{}] and recordCount[{}]", blockNum++,
                                                        block.getRowCount());

                                        logger.info("doReadRecordsSpill: {}", BlockUtils.rowToString(block, 0));
                                        assertNotNull(BlockUtils.rowToString(block, 0));
                                }
                        }
                }
        }

        private void mockGlueTable(Map<String, String> parameters) {
                when(glue.getTable(any(GetTableRequest.class))).thenReturn(GetTableResponse.builder()
                                .table(Table.builder().name(TEST_TABLE).databaseName(DEFAULT_SCHEMA).parameters(parameters).build())
                                .build());
        }

        private ReadRecordsRequest readRequest(TableName tableName, Schema schema, Map<String, String> qptArguments) {
                S3SpillLocation splitLoc = S3SpillLocation.newBuilder().withBucket(UUID.randomUUID().toString())
                                .withSplitId(UUID.randomUUID().toString()).withQueryId(UUID.randomUUID().toString())
                                .withIsDirectory(true).build();
                return new ReadRecordsRequest(IDENTITY, DEFAULT_CATALOG, QUERY_ID, tableName, schema,
                                Split.newBuilder(splitLoc, keyFactory.create()).build(),
                                new Constraints(Collections.emptyMap(), Collections.emptyList(), Collections.emptyList(), DEFAULT_NO_LIMIT, qptArguments, null),
                                1_500_000L, 0L);
        }

        @Test
        public void withGlueTableProperties_replacesRequestTableProperties() {
                mockGlueTable(ImmutableMap.of(
                                "componenttype", "view",
                                "query", "g.V().hasLabel('person').valueMap()",
                                "prefix_ex", "http://example.com/",
                                "classification", "neptune"));
                Schema requestSchema = SchemaBuilder.newBuilder()
                                .addMetadata("componenttype", "view")
                                .addMetadata("query", "g.V().hasLabel('other').valueMap()")
                                .addMetadata("glabel", "other")
                                .addMetadata("querymode", "sparql")
                                .addMetadata("sparql", "select * where { ?s ?p ?o }")
                                .addMetadata("PREFIX_other", "http://example.org/other/")
                                .addMetadata("unrelated", "kept")
                                .addStringField("name")
                                .build();

                ReadRecordsRequest result = handler.withGlueTableProperties(readRequest(TABLE_NAME, requestSchema, Collections.emptyMap()));

                Map<String, String> metadata = result.getSchema().getCustomMetadata();
                assertEquals("view", metadata.get("componenttype"));
                assertEquals("g.V().hasLabel('person').valueMap()", metadata.get("query"));
                assertEquals("http://example.com/", metadata.get("prefix_ex"));
                assertNull(metadata.get("glabel"));
                assertNull(metadata.get("querymode"));
                assertNull(metadata.get("sparql"));
                assertFalse(metadata.containsKey("PREFIX_other"));
                assertFalse(metadata.containsKey("classification"));
                assertEquals("kept", metadata.get("unrelated"));
                assertEquals(requestSchema.getFields(), result.getSchema().getFields());
                assertEquals(TABLE_NAME, result.getTableName());
        }

        @Test
        public void withGlueTableProperties_rejectsOtherDatabase() {
                ReadRecordsRequest request = readRequest(new TableName("other_database", TEST_TABLE), schemaPGQueryForRead, Collections.emptyMap());

                assertThrows(AthenaConnectorException.class, () -> handler.withGlueTableProperties(request));
                verifyNoInteractions(glue);
        }

        @Test
        public void withGlueTableProperties_usesRequestDatabaseWhenNotConfigured() {
                NeptuneRecordHandler unconfigured = new NeptuneRecordHandler(amazonS3, awsSecretsManager, athena, neptuneConnection, glue, ImmutableMap.of());
                mockGlueTable(ImmutableMap.of("componenttype", "vertex"));

                unconfigured.withGlueTableProperties(readRequest(new TableName("other_database", TEST_TABLE), schemaPGVertexForRead, Collections.emptyMap()));

                org.mockito.ArgumentCaptor<GetTableRequest> captor = org.mockito.ArgumentCaptor.forClass(GetTableRequest.class);
                verify(glue).getTable(captor.capture());
                assertEquals("other_database", captor.getValue().databaseName());
                assertNull(captor.getValue().catalogId());
        }

        @Test
        public void doReadRecords_glueTableMissing_doesNotQueryNeptune() {
                when(glue.getTable(any(GetTableRequest.class))).thenThrow(EntityNotFoundException.builder().message("not found").build());
                ReadRecordsRequest request = readRequest(TABLE_NAME, schemaPGQueryForRead, Collections.emptyMap());

                AthenaConnectorException e = assertThrows(AthenaConnectorException.class, () -> handler.doReadRecords(allocator, request));
                assertEquals(FederationSourceErrorCode.ENTITY_NOT_FOUND_EXCEPTION.toString(), e.getErrorDetails().errorCode());
                verify(neptuneConnection, never()).getNeptuneClientConnection();
        }

        @Test
        public void withGlueTableProperties_usesConfiguredDatabaseAndCatalog() {
                NeptuneRecordHandler withCatalog = new NeptuneRecordHandler(amazonS3, awsSecretsManager, athena, neptuneConnection, glue,
                                ImmutableMap.of("glue_database_name", DEFAULT_SCHEMA, "glue_catalog", "123456789012"));
                mockGlueTable(ImmutableMap.of("componenttype", "vertex"));

                withCatalog.withGlueTableProperties(readRequest(TABLE_NAME, schemaPGVertexForRead, Collections.emptyMap()));

                org.mockito.ArgumentCaptor<GetTableRequest> captor = org.mockito.ArgumentCaptor.forClass(GetTableRequest.class);
                verify(glue).getTable(captor.capture());
                assertEquals(DEFAULT_SCHEMA, captor.getValue().databaseName());
                assertEquals(TEST_TABLE, captor.getValue().name());
                assertEquals("123456789012", captor.getValue().catalogId());
        }

        @Test
        public void readWithConstraint_queryPassthrough_doesNotReadGlue() throws Exception {
                NeptuneRecordHandler passthroughHandler = new NeptuneRecordHandler(amazonS3, awsSecretsManager, athena, neptuneConnection, glue,
                                ImmutableMap.of("glue_database_name", DEFAULT_SCHEMA, "enable_query_passthrough", "true"));
                Map<String, String> qptArguments = ImmutableMap.of(
                                "schemaFunctionName", "system.traverse",
                                "DATABASE", DEFAULT_SCHEMA,
                                "COLLECTION", TEST_TABLE,
                                "COMPONENTTYPE", "vertex",
                                "TRAVERSE", "g.V().hasLabel('default')");

                assertThrows(RuntimeException.class,
                                () -> passthroughHandler.doReadRecords(allocator, readRequest(TABLE_NAME, schemaPGVertexForRead, qptArguments)));
                verify(neptuneConnection).getNeptuneClientConnection();
                verifyNoInteractions(glue);
        }

        private class ByteHolder {
                private byte[] bytes;

                public void setBytes(byte[] bytes) {
                        this.bytes = bytes;
                }

                public byte[] getBytes() {
                        return bytes;
                }
        }
}
