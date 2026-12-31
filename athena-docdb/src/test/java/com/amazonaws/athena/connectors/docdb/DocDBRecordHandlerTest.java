/*-
 * #%L
 * athena-mongodb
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
package com.amazonaws.athena.connectors.docdb;

import com.amazonaws.athena.connector.lambda.data.Block;
import com.amazonaws.athena.connector.lambda.data.BlockAllocator;
import com.amazonaws.athena.connector.lambda.data.BlockAllocatorImpl;
import com.amazonaws.athena.connector.lambda.data.BlockUtils;
import com.amazonaws.athena.connector.lambda.data.S3BlockSpillReader;
import com.amazonaws.athena.connector.lambda.data.SchemaBuilder;
import com.amazonaws.athena.connector.lambda.domain.Split;
import com.amazonaws.athena.connector.lambda.domain.TableName;
import com.amazonaws.athena.connector.lambda.domain.predicate.Constraints;
import com.amazonaws.athena.connector.lambda.domain.predicate.QueryPlan;
import com.amazonaws.athena.connector.lambda.domain.predicate.Range;
import com.amazonaws.athena.connector.lambda.domain.predicate.SortedRangeSet;
import com.amazonaws.athena.connector.lambda.domain.predicate.ValueSet;
import com.amazonaws.athena.connector.lambda.domain.spill.S3SpillLocation;
import com.amazonaws.athena.connector.lambda.domain.spill.SpillLocation;
import com.amazonaws.athena.connector.lambda.metadata.GetTableRequest;
import com.amazonaws.athena.connector.lambda.metadata.GetTableResponse;
import com.amazonaws.athena.connector.lambda.records.ReadRecordsRequest;
import com.amazonaws.athena.connector.lambda.records.ReadRecordsResponse;
import com.amazonaws.athena.connector.lambda.records.RecordResponse;
import com.amazonaws.athena.connector.lambda.records.RemoteReadRecordsResponse;
import com.amazonaws.athena.connector.lambda.security.EncryptionKeyFactory;
import com.amazonaws.athena.connector.lambda.security.LocalKeyFactory;
import com.google.common.collect.ImmutableList;
import com.google.common.io.ByteStreams;
import com.mongodb.DBRef;
import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import io.substrait.proto.Expression;
import io.substrait.proto.FetchRel;
import io.substrait.proto.Plan;
import io.substrait.proto.PlanRel;
import io.substrait.proto.ReadRel;
import io.substrait.proto.Rel;
import io.substrait.proto.RelRoot;
import io.substrait.proto.SortField;
import io.substrait.proto.SortRel;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.Types;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TestName;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.invocation.InvocationOnMock;
import org.mockito.junit.MockitoJUnitRunner;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.services.athena.AthenaClient;
import software.amazon.awssdk.services.glue.GlueClient;
import software.amazon.awssdk.services.secretsmanager.SecretsManagerClient;

import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.athena.AthenaClient;
import software.amazon.awssdk.services.glue.GlueClient;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.secretsmanager.SecretsManagerClient;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static com.amazonaws.athena.connector.lambda.domain.predicate.Constraints.DEFAULT_NO_LIMIT;
import static com.amazonaws.athena.connectors.docdb.DocDBMetadataHandler.DOCDB_CONN_STR;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@RunWith(MockitoJUnitRunner.class)
public class DocDBRecordHandlerTest
        extends TestBase
{
    private static final Logger logger = LoggerFactory.getLogger(DocDBRecordHandlerTest.class);

    private static final String COL3 = "col3";
    private static final double VALUE_22_0 = 22.0D;
    private static final long SPILL_SIZE_LARGE = 100_000_000_000L;
    private static final int EXPECTED_ROW_COUNT_ONE = 1;
    private static final String QUERY_ID_PREFIX = "queryId-";
    private static final String EXAMPLE_DATABASE = "example";
    private static final String TPCDS_COLLECTION = "tpcds";
    private static final String STRING_ID = "01a24067-6824-7083-bd06-7bd285238765";
    private DocDBRecordHandler handler;
    private BlockAllocator allocator;
    private List<ByteHolder> mockS3Storage = new ArrayList<>();
    private S3Client amazonS3;
    private S3BlockSpillReader spillReader;
    private Schema schemaForRead;
    private EncryptionKeyFactory keyFactory = new LocalKeyFactory();
    private DocDBMetadataHandler mdHandler;

    private static final SpillLocation SPILL_LOCATION = S3SpillLocation.newBuilder()
            .withBucket(UUID.randomUUID().toString())
            .withSplitId(UUID.randomUUID().toString())
            .withQueryId(UUID.randomUUID().toString())
            .withIsDirectory(true)
            .build();

    @Rule
    public TestName testName = new TestName();

    @Mock
    private DocDBConnectionFactory connectionFactory;

    @Mock
    private MongoClient mockClient;

    @Mock
    private SecretsManagerClient mockSecretsManager;

    @Mock
    private AthenaClient mockAthena;

    @Mock
    private GlueClient awsGlue;

    @Mock
    private SecretsManagerClient secretsManager;

    @Mock
    MongoDatabase mockDatabase;

    @Mock
    MongoCollection mockCollection;

    @Mock
    FindIterable mockIterable;

    @Before
    public void setUp()
    {
        logger.info("{}: enter", testName.getMethodName());

        // Set AWS region for tests to avoid SdkClientException
        System.setProperty("aws.region", "us-east-1");

        schemaForRead = SchemaBuilder.newBuilder()
                .addField("col1", new ArrowType.Int(32, true))
                .addField("col2", new ArrowType.Utf8())
                .addField("col3", new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE))
                .addField("int", Types.MinorType.INT.getType())
                .addField("tinyint", Types.MinorType.TINYINT.getType())
                .addField("smallint", Types.MinorType.SMALLINT.getType())
                .addField("bigint", Types.MinorType.BIGINT.getType())
                .addField("uint1", Types.MinorType.UINT1.getType())
                .addField("uint2", Types.MinorType.UINT2.getType())
                .addField("uint4", Types.MinorType.UINT4.getType())
                .addField("uint8", Types.MinorType.UINT8.getType())
                .addField("float4", Types.MinorType.FLOAT4.getType())
                .addField("float8", Types.MinorType.FLOAT8.getType())
                .addField("bit", Types.MinorType.BIT.getType())
                .addField("varchar", Types.MinorType.VARCHAR.getType())
                .addField("varbinary", Types.MinorType.VARBINARY.getType())
                .addField("decimal", new ArrowType.Decimal(10, 2))
                .addField("decimalLong", new ArrowType.Decimal(36, 2))
                .addField("unsupported", Types.MinorType.VARCHAR.getType())
                .addStructField("struct")
                .addChildField("struct", "struct_string", Types.MinorType.VARCHAR.getType())
                .addChildField("struct", "struct_int", Types.MinorType.INT.getType())
                .addListField("list", Types.MinorType.VARCHAR.getType())
                .build();

        when(connectionFactory.getOrCreateConn(nullable(String.class))).thenReturn(mockClient);

        allocator = new BlockAllocatorImpl();

        amazonS3 = mock(S3Client.class);
        mockDatabase = mock(MongoDatabase.class);
        mockCollection = mock(MongoCollection.class);
        mockIterable = mock(FindIterable.class);

        when(mockClient.getDatabase(eq(DEFAULT_SCHEMA))).thenReturn(mockDatabase);
        when(mockDatabase.getCollection(eq(TEST_TABLE))).thenReturn(mockCollection);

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

        handler = new DocDBRecordHandler(amazonS3, mockSecretsManager, mockAthena, connectionFactory, com.google.common.collect.ImmutableMap.of());
        spillReader = new S3BlockSpillReader(amazonS3, allocator);
        mdHandler = new DocDBMetadataHandler(awsGlue, connectionFactory, new LocalKeyFactory(), secretsManager, mockAthena, "spillBucket", "spillPrefix", com.google.common.collect.ImmutableMap.of());
    }

    @After
    public void after()
    {
        allocator.close();
        logger.info("{}: exit ", testName.getMethodName());
    }

    @Test
    public void doReadRecordsNoSpill()
            throws Exception
    {
        List<Document> documents = new ArrayList<>();

        int docNum = 11;
        Document doc1 = DocumentGenerator.makeRandomRow(schemaForRead.getFields(), docNum++);
        documents.add(doc1);
        doc1.put(COL3, VALUE_22_0);

        Document doc2 = DocumentGenerator.makeRandomRow(schemaForRead.getFields(), docNum++);
        documents.add(doc2);
        doc2.put(COL3, VALUE_22_0);

        Document doc3 = DocumentGenerator.makeRandomRow(schemaForRead.getFields(), docNum++);
        documents.add(doc3);
        doc3.put(COL3, 21.0D);
        doc3.put("unsupported", new UnsupportedType());

        when(mockCollection.find(nullable(Document.class))).thenAnswer((InvocationOnMock invocationOnMock) -> {
            logger.info("doReadRecordsNoSpill: query[{}]", invocationOnMock.getArguments()[0]);
            return mockIterable;
        });
        when(mockIterable.projection(nullable(Document.class))).thenAnswer((InvocationOnMock invocationOnMock) -> {
            logger.info("doReadRecordsNoSpill: projection[{}]", invocationOnMock.getArguments()[0]);
            return mockIterable;
        });
        when(mockIterable.batchSize(anyInt())).thenReturn(mockIterable);
        when(mockIterable.iterator()).thenReturn(new StubbingCursor(documents.iterator()));

        Map<String, ValueSet> constraintsMap = new HashMap<>();
        constraintsMap.put(COL3, SortedRangeSet.copyOf(Types.MinorType.FLOAT8.getType(),
                ImmutableList.of(Range.equal(allocator, Types.MinorType.FLOAT8.getType(), VALUE_22_0)), false));

        S3SpillLocation splitLoc = S3SpillLocation.newBuilder()
                .withBucket(UUID.randomUUID().toString())
                .withSplitId(UUID.randomUUID().toString())
                .withQueryId(UUID.randomUUID().toString())
                .withIsDirectory(true)
                .build();

        ReadRecordsRequest request = new ReadRecordsRequest(IDENTITY,
                DEFAULT_CATALOG,
                QUERY_ID_PREFIX + System.currentTimeMillis(),
                TABLE_NAME,
                schemaForRead,
                Split.newBuilder(splitLoc, keyFactory.create()).add(DOCDB_CONN_STR, CONNECTION_STRING).build(),
                new Constraints(constraintsMap, Collections.emptyList(), Collections.emptyList(), DEFAULT_NO_LIMIT, Collections.emptyMap(), null),
                SPILL_SIZE_LARGE, //100GB don't expect this to spill
                SPILL_SIZE_LARGE
        );

        RecordResponse rawResponse = handler.doReadRecords(allocator, request);

        assertTrue(rawResponse instanceof ReadRecordsResponse);

        ReadRecordsResponse response = (ReadRecordsResponse) rawResponse;
        logger.info("doReadRecordsNoSpill: rows[{}]", response.getRecordCount());

        assertTrue(response.getRecords().getRowCount() == 2);
        logger.info("doReadRecordsNoSpill: {}", BlockUtils.rowToString(response.getRecords(), 0));
    }

    @Test
    public void doReadRecordsSpill()
            throws Exception
    {
        List<Document> documents = new ArrayList<>();

        for (int docNum = 0; docNum < 20_000; docNum++) {
            documents.add(DocumentGenerator.makeRandomRow(schemaForRead.getFields(), docNum));
        }

        when(mockCollection.find(nullable(Document.class))).thenAnswer((InvocationOnMock invocationOnMock) -> {
            logger.info("doReadRecordsNoSpill: query[{}]", invocationOnMock.getArguments()[0]);
            return mockIterable;
        });
        when(mockIterable.projection(nullable(Document.class))).thenAnswer((InvocationOnMock invocationOnMock) -> {
            logger.info("doReadRecordsNoSpill: projection[{}]", invocationOnMock.getArguments()[0]);
            return mockIterable;
        });
        when(mockIterable.batchSize(anyInt())).thenReturn(mockIterable);
        when(mockIterable.iterator()).thenReturn(new StubbingCursor(documents.iterator()));

        Map<String, ValueSet> constraintsMap = new HashMap<>();
        constraintsMap.put(COL3, SortedRangeSet.copyOf(Types.MinorType.FLOAT8.getType(),
                ImmutableList.of(Range.greaterThan(allocator, Types.MinorType.FLOAT8.getType(), -10000D)), false));

        S3SpillLocation splitLoc = S3SpillLocation.newBuilder()
                .withBucket(UUID.randomUUID().toString())
                .withSplitId(UUID.randomUUID().toString())
                .withQueryId(UUID.randomUUID().toString())
                .withIsDirectory(true)
                .build();

        ReadRecordsRequest request = new ReadRecordsRequest(IDENTITY,
                DEFAULT_CATALOG,
                QUERY_ID_PREFIX + System.currentTimeMillis(),
                TABLE_NAME,
                schemaForRead,
                Split.newBuilder(splitLoc, keyFactory.create()).add(DOCDB_CONN_STR, CONNECTION_STRING).build(),
                new Constraints(constraintsMap, Collections.emptyList(), Collections.emptyList(), DEFAULT_NO_LIMIT, Collections.emptyMap(), null),
                1_500_000L, //~1.5MB so we should see some spill
                0L
        );
        RecordResponse rawResponse = handler.doReadRecords(allocator, request);

        assertTrue(rawResponse instanceof RemoteReadRecordsResponse);

        try (RemoteReadRecordsResponse response = (RemoteReadRecordsResponse) rawResponse) {
            logger.info("doReadRecordsSpill: remoteBlocks[{}]", response.getRemoteBlocks().size());

            assertTrue(response.getNumberBlocks() > 1);

            int blockNum = 0;
            for (SpillLocation next : response.getRemoteBlocks()) {
                S3SpillLocation spillLocation = (S3SpillLocation) next;
                try (Block block = spillReader.read(spillLocation, response.getEncryptionKey(), response.getSchema())) {

                    logger.info("doReadRecordsSpill: blockNum[{}] and recordCount[{}]", blockNum++, block.getRowCount());
                    // assertTrue(++blockNum < response.getRemoteBlocks().size() && block.getRowCount() > 10_000);

                    logger.info("doReadRecordsSpill: {}", BlockUtils.rowToString(block, 0));
                    assertNotNull(BlockUtils.rowToString(block, 0));
                }
            }
        }
    }

    @Test
    public void nestedStructTest()
            throws Exception
    {
        List<Document> documents = new ArrayList<>();
        Document result = new Document();
        documents.add(result);

        Document listStruct1 = new Document();
        listStruct1.put("SomeSubStruct", "someSubStruct1");
        List<Document> subList = new ArrayList<>();
        Document listSubStruct1 = new Document();
        listSubStruct1.put("SomeSubSubStruct", "someSubSubStruct");
        subList.add(listSubStruct1);
        listStruct1.put("SomeSubList", subList);
        Document listStruct2 = new Document();
        listStruct2.put("SomeSubStruct1", "someSubStruct2");
        List<Document> list = new ArrayList<>();
        list.add(listStruct1);
        list.add(listStruct1);
        Document structWithList = new Document();
        structWithList.put("SomeList", list);
        Document structWithNullList = new Document();
        structWithNullList.put("SomeNullList", null);

        Document simpleSubStruct = new Document();
        simpleSubStruct.put("SomeSimpleSubStruct", "someSimpleSubStruct");
        structWithList.put("SimpleSubStruct", simpleSubStruct);
        structWithList.put("SimpleSubStructNullList", structWithNullList);

        result.put("ComplexStruct", structWithList);

        Document simpleStruct = new Document();
        simpleStruct.put("SomeSimpleStruct", "someSimpleStruct");
        result.put("SimpleStruct", simpleStruct);

        when(mockCollection.find()).thenReturn(mockIterable);
        when(mockIterable.limit(anyInt())).thenReturn(mockIterable);
        when(mockIterable.batchSize(anyInt())).thenReturn(mockIterable);
        when(mockIterable.iterator()).thenReturn(new StubbingCursor(documents.iterator()));

        GetTableRequest req = new GetTableRequest(IDENTITY, QUERY_ID, DEFAULT_CATALOG, TABLE_NAME, Collections.emptyMap());
        GetTableResponse res = mdHandler.doGetTable(allocator, req);
        logger.info("doGetTable - {}", res);

        when(mockCollection.find(nullable(Document.class))).thenAnswer((InvocationOnMock invocationOnMock) -> {
            logger.info("doReadRecordsNoSpill: query[{}]", invocationOnMock.getArguments()[0]);
            return mockIterable;
        });
        when(mockIterable.projection(nullable(Document.class))).thenAnswer((InvocationOnMock invocationOnMock) -> {
            logger.info("doReadRecordsNoSpill: projection[{}]", invocationOnMock.getArguments()[0]);
            return mockIterable;
        });
        when(mockIterable.batchSize(anyInt())).thenReturn(mockIterable);
        when(mockIterable.iterator()).thenReturn(new StubbingCursor(documents.iterator()));


        Map<String, ValueSet> constraintsMap = new HashMap<>();
        S3SpillLocation splitLoc = S3SpillLocation.newBuilder()
                .withBucket(UUID.randomUUID().toString())
                .withSplitId(UUID.randomUUID().toString())
                .withQueryId(UUID.randomUUID().toString())
                .withIsDirectory(true)
                .build();

        ReadRecordsRequest request = new ReadRecordsRequest(IDENTITY,
                DEFAULT_CATALOG,
                QUERY_ID_PREFIX + System.currentTimeMillis(),
                TABLE_NAME,
                res.getSchema(),
                Split.newBuilder(splitLoc, keyFactory.create()).add(DOCDB_CONN_STR, CONNECTION_STRING).build(),
                new Constraints(constraintsMap, Collections.emptyList(), Collections.emptyList(), DEFAULT_NO_LIMIT, Collections.emptyMap(), null),
                SPILL_SIZE_LARGE, //100GB don't expect this to spill
                SPILL_SIZE_LARGE
        );

        RecordResponse rawResponse = handler.doReadRecords(allocator, request);

        assertTrue(rawResponse instanceof ReadRecordsResponse);

        ReadRecordsResponse response = (ReadRecordsResponse) rawResponse;
        logger.info("doReadRecordsNoSpill: rows[{}]", response.getRecordCount());
        logger.info("doReadRecordsNoSpill: {}", BlockUtils.rowToString(response.getRecords(), 0));
        assertEquals(EXPECTED_ROW_COUNT_ONE, response.getRecordCount());
        String expectedString = "[ComplexStruct : {[SomeList : {{[SomeSubStruct : someSubStruct1]," +
                "[SomeSubList : {{[SomeSubSubStruct : someSubSubStruct]}}]}," +
                "{[SomeSubStruct : someSubStruct1],[SomeSubList : {{[SomeSubSubStruct : someSubSubStruct]}}]}}]," +
                "[SimpleSubStruct : {[SomeSimpleSubStruct : someSimpleSubStruct]}]," +
                "[SimpleSubStructNullList : {[SomeNullList : null]}]}], [SimpleStruct : {[SomeSimpleStruct : someSimpleStruct]}]";
        assertEquals(expectedString, BlockUtils.rowToString(response.getRecords(), 0));
    }

    @Test
    public void dbRefTest()
            throws Exception
    {
        ObjectId id = ObjectId.get();

        List<Document> documents = new ArrayList<>();
        Document result = new Document();
        documents.add(result);
        result.put("DbRef", new DBRef("otherDb", "otherColl", id));

        Document simpleStruct = new Document();
        simpleStruct.put("SomeSimpleStruct", "someSimpleStruct");
        result.put("SimpleStruct", simpleStruct);

        when(mockCollection.find()).thenReturn(mockIterable);
        when(mockIterable.limit(anyInt())).thenReturn(mockIterable);
        when(mockIterable.batchSize(anyInt())).thenReturn(mockIterable);
        when(mockIterable.iterator()).thenReturn(new StubbingCursor(documents.iterator()));

        GetTableRequest req = new GetTableRequest(IDENTITY, QUERY_ID, DEFAULT_CATALOG, TABLE_NAME,Collections.emptyMap());
        GetTableResponse res = mdHandler.doGetTable(allocator, req);
        logger.info("doGetTable - {}", res);

        when(mockCollection.find(nullable(Document.class))).thenAnswer((InvocationOnMock invocationOnMock) -> {
            logger.info("doReadRecordsNoSpill: query[{}]", invocationOnMock.getArguments()[0]);
            return mockIterable;
        });
        when(mockIterable.projection(nullable(Document.class))).thenAnswer((InvocationOnMock invocationOnMock) -> {
            logger.info("doReadRecordsNoSpill: projection[{}]", invocationOnMock.getArguments()[0]);
            return mockIterable;
        });
        when(mockIterable.batchSize(anyInt())).thenReturn(mockIterable);
        when(mockIterable.iterator()).thenReturn(new StubbingCursor(documents.iterator()));


        Map<String, ValueSet> constraintsMap = new HashMap<>();
        S3SpillLocation splitLoc = S3SpillLocation.newBuilder()
                .withBucket(UUID.randomUUID().toString())
                .withSplitId(UUID.randomUUID().toString())
                .withQueryId(UUID.randomUUID().toString())
                .withIsDirectory(true)
                .build();

        ReadRecordsRequest request = new ReadRecordsRequest(IDENTITY,
                DEFAULT_CATALOG,
                "queryId-" + System.currentTimeMillis(),
                TABLE_NAME,
                res.getSchema(),
                Split.newBuilder(splitLoc, keyFactory.create()).add(DOCDB_CONN_STR, CONNECTION_STRING).build(),
                new Constraints(constraintsMap,Collections.emptyList(), Collections.emptyList(), DEFAULT_NO_LIMIT, Collections.emptyMap(), null),
                100_000_000_000L, //100GB don't expect this to spill
                100_000_000_000L
        );

        RecordResponse rawResponse = handler.doReadRecords(allocator, request);

        assertTrue(rawResponse instanceof ReadRecordsResponse);

        ReadRecordsResponse response = (ReadRecordsResponse) rawResponse;
        logger.info("doReadRecordsNoSpill: rows[{}]", response.getRecordCount());
        logger.info("doReadRecordsNoSpill: {}", BlockUtils.rowToString(response.getRecords(), 0));
        assertTrue(response.getRecordCount() == 1);
        String expectedString = "[DbRef : {[_db : otherDb],[_ref : otherColl],[_id : " + id.toHexString() + "]}], [SimpleStruct : {[SomeSimpleStruct : someSimpleStruct]}]";
        assertEquals(expectedString, BlockUtils.rowToString(response.getRecords(), 0));
    }

    @Test
    public void testStringIdFromConstraints() throws Exception
    {
        ValueSet ids = SortedRangeSet.of(Range.equal(allocator, Types.MinorType.VARCHAR.getType(), STRING_ID));
        assertIdFilter(Map.of("translate_object_id", "false"), Map.of("_id", ids), null, STRING_ID);
    }

    @Test
    public void testStringIdFromQueryPlan() throws Exception
    {
        // SELECT _id FROM test_table WHERE _id = '01a24067-6824-7083-bd06-7bd285238765'
        QueryPlan plan = getQueryPlan("EhMaERABGg1lcXVhbDphbnlfYW55GmwSagpjEmESHQobEgsKA19pZBIECgJiADoMCgp0ZXN0X3RhYmxlGkAaPggBGgIKACIKGggSBgoCEgAiACIqGigKJmIkMDFhMjQwNjctNjgyNC03MDgzLWJkMDYtN2JkMjg1MjM4NzY1EgNfaWQ=");
        assertIdFilter(Map.of("translate_object_id", "false"), Collections.emptyMap(), plan, STRING_ID);
    }

    @Test
    public void testTranslateObjectIdByDefault() throws Exception
    {
        ObjectId id = new ObjectId("4ecbe7f9e8c1c9092c000027");
        ValueSet ids = SortedRangeSet.of(Range.equal(allocator, Types.MinorType.VARCHAR.getType(), id.toHexString()));
        assertIdFilter(Collections.emptyMap(), Map.of("_id", ids), null, id);
    }

    private void assertIdFilter(Map<String, String> config, Map<String, ValueSet> summary, QueryPlan plan, Object expectedId) throws Exception
    {
        DocDBRecordHandler recordHandler = new DocDBRecordHandler(amazonS3, mockSecretsManager, mockAthena, connectionFactory, config);
        when(mockCollection.find(any(Document.class))).thenReturn(mockIterable);
        when(mockIterable.projection(any(Document.class))).thenReturn(mockIterable);
        when(mockIterable.batchSize(anyInt())).thenReturn(mockIterable);
        when(mockIterable.iterator()).thenReturn(new StubbingCursor<>(Collections.emptyIterator()));

        Schema schema = SchemaBuilder.newBuilder().addField("_id", Types.MinorType.VARCHAR.getType()).build();
        Split split = Split.newBuilder(SPILL_LOCATION, keyFactory.create()).add(DOCDB_CONN_STR, CONNECTION_STRING).build();
        Constraints constraints = new Constraints(summary, Collections.emptyList(), Collections.emptyList(), DEFAULT_NO_LIMIT, Collections.emptyMap(), plan);
        try (ReadRecordsRequest request = new ReadRecordsRequest(IDENTITY, DEFAULT_CATALOG, QUERY_ID, TABLE_NAME,
                schema, split, constraints, SPILL_SIZE_LARGE, SPILL_SIZE_LARGE);
                RecordResponse response = recordHandler.doReadRecords(allocator, request)) {
            verify(mockCollection).find(new Document("_id", new Document("$eq", expectedId)));
        }
    }

    @Test
    public void testReadWithLimitFromQueryPlan() throws Exception
    {
        // SELECT col1, col2, col3 FROM test_table WHERE col1 IN (123, 456, 789) limit 5
        QueryPlan queryPlan = getQueryPlan("ChsIARIXL2Z1bmN0aW9uc19ib29sZWFuLnlhbWwKHggCEhovZnVuY3Rpb25zX2NvbXBhcmlzb24ueWFtbBINGgsIARoHb3I6Ym9vbBIVGhMIAhABGg1lcXVhbDphbnlfYW55Go4CEosCCvYBGvMBCgIKABLqATrnAQoHEgUKAwMEBRK5ARK2AQoCCgASPgo8CgIKABIoCgRDT0wxCgRDT0wyCgRDT0wzEhQKBCoCEAEKBGICEAEKBFoCEAEYAjoMCgpURVNUX1RBQkxFGnAabhoECgIQASIgGh4aHAgBGgQKAhABIgoaCBIGCgISACIAIgYaBAoCKHsiIRofGh0IARoECgIQASIKGggSBgoCEgAiACIHGgUKAyjIAyIhGh8aHQgBGgQKAhABIgoaCBIGCgISACIAIgcaBQoDKJUGGggSBgoCEgAiABoKEggKBBICCAEiABoKEggKBBICCAIiACAFEgRDT0wxEgRDT0wyEgRDT0wz");

        // Prepare docs > limit
        List<Document> documents = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            documents.add(DocumentGenerator.makeRandomRow(schemaForRead.getFields(), i));
        }

        // Mock Mongo iterable
        when(mockCollection.find(any(Document.class))).thenReturn(mockIterable);
        when(mockIterable.projection(any(Document.class))).thenReturn(mockIterable);
        when(mockIterable.limit(anyInt())).thenReturn(mockIterable);
        when(mockIterable.batchSize(anyInt())).thenReturn(mockIterable);
        when(mockIterable.iterator()).thenReturn(new StubbingCursor(documents.iterator()));

        Split split = Split.newBuilder(SPILL_LOCATION, keyFactory.create())
                .add(DOCDB_CONN_STR, CONNECTION_STRING)
                .build();

        Constraints constraints = new Constraints(
                Collections.emptyMap(),
                Collections.emptyList(),
                Collections.emptyList(),
                DEFAULT_NO_LIMIT,
                Collections.emptyMap(),
                queryPlan
        );

        ReadRecordsRequest request = new ReadRecordsRequest(
                IDENTITY,
                DEFAULT_CATALOG,
                QUERY_ID,
                TABLE_NAME,
                schemaForRead,
                split,
                constraints,
                100_000_000_000L,
                100_000_000_000L
        );

        RecordResponse rawResponse = handler.doReadRecords(allocator, request);
        assertTrue(rawResponse instanceof ReadRecordsResponse);
        ReadRecordsResponse response = (ReadRecordsResponse) rawResponse;

        assertEquals(5, response.getRecords().getRowCount());
    }

    @Test
    public void testReadWithLimitAndOrderByFromQueryPlan() throws Exception
    {
        // SELECT * FROM test_table ORDER BY col1 DESC LIMIT 5
        QueryPlan queryPlan = getQueryPlan("GqgBEqUBCpABGo0BCgIKABKEASqBAQoCCgASbTprCgcSBQoDAwQFEj4KPAoCCgASKAoEQ09MMQoEQ09MMgoEQ09MMxIUCgQqAhABCgRiAhABCgRaAhABGAI6DAoKVEVTVF9UQUJMRRoIEgYKAhIAIgAaChIICgQSAggBIgAaChIICgQSAggCIgAaDAoIEgYKAhIAIgAQAyAFEgRDT0wxEgRDT0wyEgRDT0wz");

        List<Document> documents = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            documents.add(DocumentGenerator.makeRandomRow(schemaForRead.getFields(), i));
        }

        when(mockCollection.find(nullable(Document.class))).thenReturn(mockIterable);
        when(mockIterable.projection(nullable(Document.class))).thenReturn(mockIterable);
        when(mockIterable.sort(any(Document.class))).thenReturn(mockIterable);
        when(mockIterable.limit(anyInt())).thenReturn(mockIterable);
        when(mockIterable.batchSize(anyInt())).thenReturn(mockIterable);
        when(mockIterable.iterator()).thenReturn(new StubbingCursor(documents.iterator()));

        Split split = Split.newBuilder(SPILL_LOCATION, keyFactory.create())
                .add(DOCDB_CONN_STR, CONNECTION_STRING)
                .build();

        Constraints constraints = new Constraints(
                Collections.emptyMap(),
                Collections.emptyList(),
                Collections.emptyList(),
                DEFAULT_NO_LIMIT,
                Collections.emptyMap(),
                queryPlan
        );

        ReadRecordsRequest request = new ReadRecordsRequest(
                IDENTITY,
                DEFAULT_CATALOG,
                QUERY_ID,
                TABLE_NAME,
                schemaForRead,
                split,
                constraints,
                100_000_000_000L,
                100_000_000_000L
        );

        RecordResponse rawResponse = handler.doReadRecords(allocator, request);
        assertTrue(rawResponse instanceof ReadRecordsResponse);
        ReadRecordsResponse response = (ReadRecordsResponse) rawResponse;

        assertEquals(5, response.getRecords().getRowCount());
    }

    @Test
    public void testReadWithLimitFromConstraintsOnly() throws Exception
    {
        int limitValue = 4;

        List<Document> documents = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            documents.add(DocumentGenerator.makeRandomRow(schemaForRead.getFields(), i));
        }

        when(mockCollection.find(nullable(Document.class))).thenReturn(mockIterable);
        when(mockIterable.projection(nullable(Document.class))).thenReturn(mockIterable);
        when(mockIterable.limit(anyInt())).thenReturn(mockIterable);
        when(mockIterable.batchSize(anyInt())).thenReturn(mockIterable);
        when(mockIterable.iterator()).thenReturn(new StubbingCursor(documents.iterator()));

        Split split = Split.newBuilder(SPILL_LOCATION, keyFactory.create())
                .add(DOCDB_CONN_STR, CONNECTION_STRING)
                .build();

        Constraints constraints = new Constraints(
                Collections.emptyMap(),
                Collections.emptyList(),
                Collections.emptyList(),
                limitValue, // limit from constraints
                Collections.emptyMap(),
                null
        );

        ReadRecordsRequest request = new ReadRecordsRequest(
                IDENTITY,
                DEFAULT_CATALOG,
                QUERY_ID,
                TABLE_NAME,
                schemaForRead,
                split,
                constraints,
                100_000_000_000L,
                100_000_000_000L
        );

        RecordResponse rawResponse = handler.doReadRecords(allocator, request);
        assertTrue(rawResponse instanceof ReadRecordsResponse);
        ReadRecordsResponse response = (ReadRecordsResponse) rawResponse;

        assertEquals(limitValue, response.getRecords().getRowCount());
    }

    @Test
    public void testReadWithQueryPassthrough() throws Exception
    {
        List<Document> documents = new ArrayList<>();
        Document doc1 = DocumentGenerator.makeRandomRow(schemaForRead.getFields(), 1);
        documents.add(doc1);
        Document doc2 = DocumentGenerator.makeRandomRow(schemaForRead.getFields(), 2);
        documents.add(doc2);

        MongoDatabase qptDatabase = mock(MongoDatabase.class);
        MongoCollection qptCollection = mock(MongoCollection.class);
        FindIterable qptIterable = mock(FindIterable.class);

        when(mockClient.getDatabase(eq(EXAMPLE_DATABASE))).thenReturn(qptDatabase);
        when(qptDatabase.getCollection(eq(TPCDS_COLLECTION))).thenReturn(qptCollection);

        ArgumentCaptor<Document> queryCaptor = ArgumentCaptor.forClass(Document.class);
        when(qptCollection.find(queryCaptor.capture())).thenReturn(qptIterable);
        when(qptIterable.batchSize(anyInt())).thenReturn(qptIterable);
        when(qptIterable.iterator()).thenReturn(new StubbingCursor(documents.iterator()));

        Split split = Split.newBuilder(SPILL_LOCATION, keyFactory.create())
                .add(DOCDB_CONN_STR, CONNECTION_STRING)
                .build();

        Map<String, String> qptArguments = new HashMap<>();
        qptArguments.put("schemaFunctionName", "system.query");
        qptArguments.put("DATABASE", EXAMPLE_DATABASE);
        qptArguments.put("COLLECTION", TPCDS_COLLECTION);
        qptArguments.put("FILTER", "{\"year\": 1791}");

        Constraints constraints = new Constraints(
                Collections.emptyMap(),
                Collections.emptyList(),
                Collections.emptyList(),
                DEFAULT_NO_LIMIT,
                qptArguments,
                null
        );

        ReadRecordsRequest request = new ReadRecordsRequest(
                IDENTITY,
                DEFAULT_CATALOG,
                QUERY_ID,
                TABLE_NAME,
                schemaForRead,
                split,
                constraints,
                100_000_000_000L,
                100_000_000_000L
        );

        RecordResponse rawResponse = handler.doReadRecords(allocator, request);
        assertTrue(rawResponse instanceof ReadRecordsResponse);
        ReadRecordsResponse response = (ReadRecordsResponse) rawResponse;

        assertEquals(2, response.getRecords().getRowCount());

        // Validate the filter document was correctly parsed and passed to MongoDB
        Document capturedQuery = queryCaptor.getValue();
        assertNotNull("Query filter should not be null", capturedQuery);
        assertEquals("Filter should contain year field", 1791, capturedQuery.get("year"));
    }

    private class ByteHolder
    {
        private byte[] bytes;

        public void setBytes(byte[] bytes)
        {
            this.bytes = bytes;
        }

        public byte[] getBytes()
        {
            return bytes;
        }
    }

    private Expression createFieldReference(int fieldIndex)
    {
        return Expression.newBuilder()
                .setSelection(Expression.FieldReference.newBuilder()
                        .setDirectReference(Expression.ReferenceSegment.newBuilder()
                                .setStructField(Expression.ReferenceSegment.StructField.newBuilder()
                                        .setField(fieldIndex)
                                        .build())
                                .build())
                        .build())
                .build();
    }

    private String buildBase64SubstraitPlan(int limit, boolean withOrderBy, int... sortFieldIndexes)
    {
        Rel inputRel = Rel.newBuilder()
                .setRead(ReadRel.newBuilder().build()) // base scan placeholder
                .build();

        if (withOrderBy && sortFieldIndexes != null && sortFieldIndexes.length > 0) {
            // Build SortRel first
            SortRel.Builder sortBuilder = SortRel.newBuilder();
            for (int idx : sortFieldIndexes) {
                SortField sortField = SortField.newBuilder()
                        .setExpr(createFieldReference(idx))
                        .setDirection(SortField.SortDirection.SORT_DIRECTION_ASC_NULLS_FIRST)
                        .build();
                sortBuilder.addSorts(sortField);
            }
            sortBuilder.setInput(inputRel);
            inputRel = Rel.newBuilder().setSort(sortBuilder.build()).build();
        }

        // Wrap the input (sort or plain read) inside FetchRel for LIMIT
        FetchRel fetchRel = FetchRel.newBuilder()
                .setInput(inputRel)
                .setCount(limit)
                .build();

        RelRoot relRoot = RelRoot.newBuilder()
                .setInput(Rel.newBuilder().setFetch(fetchRel).build())
                .build();

        PlanRel planRel = PlanRel.newBuilder()
                .setRoot(relRoot)
                .build();

        Plan plan = Plan.newBuilder()
                .addRelations(planRel)
                .build();

        return Base64.getEncoder().encodeToString(plan.toByteArray());
    }

    private QueryPlan getQueryPlan(String base64Plan)
    {
        return new QueryPlan("1.0", base64Plan);
    }
}
