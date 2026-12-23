/*-
 * #%L
 * athena-teradata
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
package com.amazonaws.athena.connectors.teradata;

import com.amazonaws.athena.connector.lambda.data.FieldBuilder;
import com.amazonaws.athena.connector.lambda.data.SchemaBuilder;
import com.amazonaws.athena.connector.lambda.domain.Split;
import com.amazonaws.athena.connector.lambda.domain.predicate.Constraints;
import com.amazonaws.athena.connector.lambda.domain.predicate.QueryPlan;
import com.amazonaws.athena.connector.lambda.exceptions.AthenaConnectorException;
import org.apache.arrow.vector.types.Types;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;
import software.amazon.awssdk.services.glue.model.FederationSourceErrorCode;

import java.sql.Connection;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static com.amazonaws.athena.connectors.teradata.TeradataConstants.TERADATA_QUOTE_CHARACTER;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class TeradataQueryStringBuilderTest
{
    private TeradataQueryStringBuilder queryBuilder;
    
    @Before
    public void setup()
    {
        queryBuilder = new TeradataQueryStringBuilder(TERADATA_QUOTE_CHARACTER, new TeradataFederationExpressionParser(TERADATA_QUOTE_CHARACTER));
    }

    @Test
    public void getFromClauseWithSplit_withCatalogSchemaAndTable_includesQuotedQualifiers()
    {
        Split split = Mockito.mock(Split.class);
        String result = queryBuilder.getFromClauseWithSplit("testCatalog", "testSchema", "testTable", split);
        assertEquals(" FROM \"testCatalog\".\"testSchema\".\"testTable\" ", result);
    }

    @Test
    public void getFromClauseWithSplit_withCatalogOnly_omitsNullSchema()
    {
        Split split = Mockito.mock(Split.class);
        String result = queryBuilder.getFromClauseWithSplit("testCatalog", null, "testTable", split);
        assertEquals(" FROM \"testCatalog\".\"testTable\" ", result);
    }

    @Test
    public void getFromClauseWithSplit_withSchemaOnly_omitsNullCatalog()
    {
        Split split = Mockito.mock(Split.class);
        String result = queryBuilder.getFromClauseWithSplit(null, "testSchema", "testTable", split);
        assertEquals(" FROM \"testSchema\".\"testTable\" ", result);
    }

    @Test
    public void getFromClauseWithSplit_withTableOnly_omitsNullCatalogAndSchema()
    {
        Split split = Mockito.mock(Split.class);
        String result = queryBuilder.getFromClauseWithSplit(null, null, "testTable", split);
        assertEquals(" FROM \"testTable\" ", result);
    }

    @Test
    public void getPartitionWhereClauses_withConcretePartitionValue_returnsEqualityClause()
    {
        Split split = Mockito.mock(Split.class);
        Mockito.when(split.getProperty(TeradataMetadataHandler.BLOCK_PARTITION_COLUMN_NAME)).thenReturn("1");
        
        List<String> result = queryBuilder.getPartitionWhereClauses(split);
        
        assertEquals(1, result.size());
        assertEquals("partition = 1", result.get(0));
    }

    @Test(expected = AthenaConnectorException.class)
    public void getPartitionWhereClauses_withNonNumericPartitionValue_throwsAthenaConnectorException()
    {
        Split split = Mockito.mock(Split.class);
        Mockito.when(split.getProperty(TeradataMetadataHandler.BLOCK_PARTITION_COLUMN_NAME))
                .thenReturn("1 OR 1=1");

        queryBuilder.getPartitionWhereClauses(split);
    }

    @Test(expected = AthenaConnectorException.class)
    public void getPartitionWhereClauses_withNullPartitionValue_throwsAthenaConnectorException()
    {
        Split split = Mockito.mock(Split.class);
        Mockito.when(split.getProperty(TeradataMetadataHandler.BLOCK_PARTITION_COLUMN_NAME)).thenReturn(null);

        queryBuilder.getPartitionWhereClauses(split);
    }

    @Test
    public void getPartitionWhereClauses_withAllPartitionsWildcard_returnsEmptyList()
    {
        Split split = Mockito.mock(Split.class);
        Mockito.when(split.getProperty(TeradataMetadataHandler.BLOCK_PARTITION_COLUMN_NAME)).thenReturn(TeradataMetadataHandler.ALL_PARTITIONS);
        
        List<String> result = queryBuilder.getPartitionWhereClauses(split);
        
        assertEquals(Collections.emptyList(), result);
    }

    @Test
    public void appendLimitOffset_withSplitAndConstraints_returnsEmptyString()
    {
        Split split = Mockito.mock(Split.class);
        Constraints constraints = Mockito.mock(Constraints.class);
        
        String result = queryBuilder.appendLimitOffset(split, constraints);
        
        assertEquals("", result);
    }

    @Test
    public void getSqlDialect_returnsTeradataSqlDialect()
    {
        assertEquals(TeradataSqlDialect.class, queryBuilder.getSqlDialect().getClass());
    }


    // Substrait plan for: SELECT employee_id FROM public.basic_write_nonexist WHERE employee_id = 'EMP001'
    private static final String QUERY_PLAN = "Ch4IARIaL2Z1bmN0aW9uc19jb21wYXJpc29uLnlhbWwSFRoTCAEQARoNZXF1YWw6YW55X2FueRrsAxLpAwrZAzrWAwoFEgMKARYSwAMSvQMKAgoAEo4DCosDCgIKABLkAgoEZGF0ZQoLZmxvYXRfdmFsdWUKBXByaWNlCgtlbXBsb3llZV9pZAoJaXNfYWN0aXZlCg1lbXBsb3llZV9uYW1lCglqb2JfdGl0bGUKB2FkZHJlc3MKCWpvaW5fZGF0ZQoJdGltZXN0YW1wCghkdXJhdGlvbgoGc2FsYXJ5CgVib251cwoFaGFzaDEKBWhhc2gyCgRjb2RlCgVkZWJpdAoFY291bnQKBmFtb3VudAoHYmFsYW5jZQoEcmF0ZQoKZGlmZmVyZW5jZRKYAQoFggECEAEKBFoCEAEKBFoCEAEKBGICEAEKBGICEAEKBGICEAEKBGICEAEKBGICEAEKBYIBAhABCgWKAgIYAQoEYgIQAQoEYgIQAQoEYgIQAQoEOgIQAQoEOgIQAQoEOgIQAQoJwgEGCAIQCiABCgQ6AhABCgnCAQYIAhAKIAEKBDoCEAEKCcIBBggCEAogAQoEOgIQARgCOh4KBnB1YmxpYwoUYmFzaWNfd3JpdGVfbm9uZXhpc3QaJhokCAEaBAoCEAEiDBoKEggKBBICCAMiACIMGgoKCGIGRU1QMDAxGgoSCAoEEgIIAyIAEgtFTVBMT1lFRV9JRDILEEoqB2lzdGhtdXM=";
    private static final List<String> REJECTED_PARTITION_VALUES = Arrays.asList(
            "0 OR 1=1--", "1\n", "-1", "", "* OR 1=1", "\u0661");

    private static Split splitWithPartition(String value)
    {
        Split split = Mockito.mock(Split.class);
        Mockito.when(split.getProperties()).thenReturn(Collections.singletonMap(TeradataMetadataHandler.BLOCK_PARTITION_COLUMN_NAME, value));
        Mockito.when(split.getProperty(TeradataMetadataHandler.BLOCK_PARTITION_COLUMN_NAME)).thenReturn(value);
        return split;
    }

    private static boolean hasInvalidInputCause(Throwable t)
    {
        for (Throwable c = t; c != null; c = c.getCause()) {
            if (c instanceof AthenaConnectorException) {
                return FederationSourceErrorCode.INVALID_INPUT_EXCEPTION.toString().equals(((AthenaConnectorException) c).getErrorDetails().errorCode());
            }
        }
        return false;
    }

    @Test
    public void partitionValue_nonDigits_rejectedBeforePrepareStatement_classicPath() throws Exception
    {
        Schema schema = SchemaBuilder.newBuilder()
                .addField(FieldBuilder.newBuilder("c1", Types.MinorType.INT.getType()).build()).build();
        Constraints constraints = Mockito.mock(Constraints.class);
        Mockito.when(constraints.getSummary()).thenReturn(Collections.emptyMap());
        for (String value : REJECTED_PARTITION_VALUES) {
            Connection connection = Mockito.mock(Connection.class);
            try {
                queryBuilder.buildSql(connection, null, "s", "t", schema, constraints, splitWithPartition(value));
                fail("accepted partition value: " + value);
            }
            catch (AthenaConnectorException expected) {
                assertEquals(FederationSourceErrorCode.INVALID_INPUT_EXCEPTION.toString(), expected.getErrorDetails().errorCode());
                assertFalse(expected.getMessage().contains(value) && !value.isEmpty());
            }
            Mockito.verify(connection, Mockito.never()).prepareStatement(Mockito.anyString());
        }
    }

    @Test
    public void partitionValue_nonDigits_rejectedBeforePrepareStatement_queryPlanPath() throws Exception
    {
        Schema schema = SchemaBuilder.newBuilder()
                .addField(FieldBuilder.newBuilder("employee_id", Types.MinorType.VARCHAR.getType()).build()).build();
        Constraints constraints = Mockito.mock(Constraints.class);
        Mockito.when(constraints.getQueryPlan()).thenReturn(new QueryPlan("v1", QUERY_PLAN));
        for (String value : REJECTED_PARTITION_VALUES) {
            Connection connection = Mockito.mock(Connection.class);
            try {
                queryBuilder.buildSql(connection, null, "", "", schema, constraints, splitWithPartition(value));
                fail("accepted partition value: " + value);
            }
            catch (RuntimeException expected) {
                // The shared query-plan code rewraps the exception, so the code is read from the cause chain.
                assertNotNull(expected.getCause());
                assertTrue(hasInvalidInputCause(expected));
            }
            Mockito.verify(connection, Mockito.never()).prepareStatement(Mockito.anyString());
        }
    }

    @Test
    public void getPartitionWhereClauses_invalidValue_messageOmitsValue()
    {
        try {
            queryBuilder.getPartitionWhereClauses(splitWithPartition("abc-marker"));
            fail("expected rejection");
        }
        catch (AthenaConnectorException expected) {
            assertFalse(expected.getMessage().contains("abc-marker"));
        }
    }
}
