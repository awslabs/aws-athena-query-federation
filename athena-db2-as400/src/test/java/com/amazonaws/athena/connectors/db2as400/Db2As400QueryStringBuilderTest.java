/*-
 * #%L
 * athena-db2-as400
 * %%
 * Copyright (C) 2019 - 2022 Amazon Web Services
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
package com.amazonaws.athena.connectors.db2as400;

import com.amazonaws.athena.connector.lambda.connection.EnvironmentConstants;
import com.amazonaws.athena.connector.lambda.data.FieldBuilder;
import com.amazonaws.athena.connector.lambda.data.SchemaBuilder;
import com.amazonaws.athena.connector.lambda.domain.Split;
import com.amazonaws.athena.connector.lambda.domain.predicate.Constraints;
import com.amazonaws.athena.connector.lambda.domain.predicate.OrderByField;
import com.amazonaws.athena.connector.lambda.domain.predicate.QueryPlan;
import com.amazonaws.athena.connector.lambda.exceptions.AthenaConnectorException;
import io.substrait.isthmus.SqlToSubstrait;
import io.substrait.isthmus.calcite.SubstraitSchema;
import io.substrait.plan.PlanProtoConverter;
import io.substrait.proto.Plan;
import org.apache.arrow.vector.types.Types;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.calcite.config.CalciteConnectionConfig;
import org.apache.calcite.config.CalciteConnectionProperty;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.prepare.CalciteCatalogReader;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.calcite.sql.SqlDialect;
import org.apache.calcite.sql.dialect.AnsiSqlDialect;
import org.apache.calcite.sql.dialect.Db2SqlDialect;
import org.apache.calcite.sql.type.SqlTypeFactoryImpl;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.util.Pair;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.testng.Assert;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.Map;

public class Db2As400QueryStringBuilderTest {
    private static final String QUOTE_CHARACTER = "\"";

    @Mock
    Split split;

    @Test
    public void testQueryBuilder()
    {
        Split split = Mockito.mock(Split.class);
        Db2As400QueryStringBuilder builder = new Db2As400QueryStringBuilder(QUOTE_CHARACTER);
        Assert.assertEquals(" FROM \"default\".table ", builder.getFromClauseWithSplit("default", "", "table", split));
        Assert.assertEquals(" FROM \"default\".schema.table ", builder.getFromClauseWithSplit("default", "schema", "table", split));
    }

    @Test
    public void getFromClauseWithSplit_plainNames_sqlUnchanged()
    {
        Split split = Mockito.mock(Split.class);
        Assert.assertEquals(" FROM MY_LIB1.tbl$#@_2 ", newBuilder().getFromClauseWithSplit(null, "MY_LIB1", "tbl$#@_2", split));
        Assert.assertEquals(" FROM \"cat\".lib.tbl ", newBuilder().getFromClauseWithSplit("cat", "lib", "tbl", split));
    }

    @Test
    public void getFromClauseWithSplit_nonNameSchemaOrTable_isRejected()
    {
        Split split = Mockito.mock(Split.class);
        for (String bad : new String[] {"A B", "A\"B", "A)B", "A,B", "A=B", "A.B", "A;B", "A-B"}) {
            Assert.assertThrows(AthenaConnectorException.class, () -> newBuilder().getFromClauseWithSplit(null, bad, "tbl", split));
            Assert.assertThrows(AthenaConnectorException.class, () -> newBuilder().getFromClauseWithSplit(null, "lib", bad, split));
        }
        // An empty table name is also rejected. An empty schema is allowed: it is left out of the FROM clause.
        Assert.assertThrows(AthenaConnectorException.class, () -> newBuilder().getFromClauseWithSplit(null, "lib", "", split));
    }

    @Test
    public void buildSql_classicPath_nonNameTable_isRejectedBeforePrepare() throws Exception
    {
        Connection connection = Mockito.mock(Connection.class);
        Split split = Mockito.mock(Split.class);
        Mockito.when(split.getProperties()).thenReturn(Collections.emptyMap());
        Assert.assertThrows(AthenaConnectorException.class,
                () -> newBuilder().buildSql(connection, null, "lib", "A B", ARROW_SCHEMA, Mockito.mock(Constraints.class), split));
        Mockito.verify(connection, Mockito.never()).prepareStatement(Mockito.anyString());
    }

    @Test
    public void testGetPartitionWhereClauses()
    {
        Db2As400QueryStringBuilder builder = new Db2As400QueryStringBuilder(QUOTE_CHARACTER);
        Split split = Mockito.mock(Split.class);
        Mockito.when(split.getProperty(Mockito.eq("partition_number"))).thenReturn("0");
        Mockito.when(split.getProperty(Mockito.eq("PARTITIONING_COLUMN"))).thenReturn("PC");
        Assert.assertEquals(List.of(" DATAPARTITIONNUM(\"PC\") = 0"), builder.getPartitionWhereClauses(split));
    }

    @Test
    public void getPartitionWhereClauses_partitioningColumnWithSpecialCharacters_returnsQuotedIdentifier()
    {
        Db2As400QueryStringBuilder builder = new Db2As400QueryStringBuilder(QUOTE_CHARACTER);
        Split split = Mockito.mock(Split.class);
        Mockito.when(split.getProperty(Mockito.eq("partition_number"))).thenReturn("0");
        Mockito.when(split.getProperty(Mockito.eq("PARTITIONING_COLUMN"))).thenReturn("\"X\") = 0 OR 1=1 --");
        Assert.assertEquals(
                List.of(" DATAPARTITIONNUM(\"\"\"X\"\") = 0 OR 1=1 --\") = 0"),
                builder.getPartitionWhereClauses(split));
    }

    @Test
    public void getSqlDialect_returnsDb2Dialect()
    {
        Db2As400QueryStringBuilder builder = new Db2As400QueryStringBuilder("\"");
        SqlDialect dialect = builder.getSqlDialect();
        Assert.assertTrue(dialect instanceof Db2SqlDialect);
    }

    @Test
    public void getSqlDialectWithCasingFilter_returnsDb2Dialect()
    {
        Db2As400QueryStringBuilder builder = new Db2As400QueryStringBuilder("\"");
        SqlDialect dialect = builder.getSqlDialect(true);
        Assert.assertTrue(dialect instanceof Db2As400Dialect);
    }

    @Test
    public void extractOrderByClause_emulatesNullsWithoutNullsKeyword()
    {
        Db2As400QueryStringBuilder builder = new Db2As400QueryStringBuilder("\"");
        Constraints constraints = Mockito.mock(Constraints.class);
        Mockito.when(constraints.getOrderByClause()).thenReturn(Arrays.asList(
                new OrderByField("ID", OrderByField.Direction.DESC_NULLS_LAST),
                new OrderByField("NAME", OrderByField.Direction.ASC_NULLS_FIRST)));
        String orderBy = builder.extractOrderByClause(constraints);
        // Db2 for i rejects the NULLS keyword (SQL0199); it must not appear in the generated clause.
        Assert.assertFalse(orderBy.toUpperCase().contains("NULLS"));
        Assert.assertEquals(
                "ORDER BY CASE WHEN \"ID\" IS NULL THEN 1 ELSE 0 END, \"ID\" DESC, "
                        + "CASE WHEN \"NAME\" IS NULL THEN 0 ELSE 1 END, \"NAME\" ASC",
                orderBy);
    }

    @Test
    public void extractOrderByClause_emptyWhenNoOrderBy()
    {
        Db2As400QueryStringBuilder builder = new Db2As400QueryStringBuilder("\"");
        Constraints constraints = Mockito.mock(Constraints.class);
        Mockito.when(constraints.getOrderByClause()).thenReturn(Collections.emptyList());
        Assert.assertEquals("", builder.extractOrderByClause(constraints));
    }

    @Test
    public void extractOrderByClause_coversRemainingNullDirections()
    {
        Db2As400QueryStringBuilder builder = new Db2As400QueryStringBuilder("\"");
        Constraints constraints = Mockito.mock(Constraints.class);
        Mockito.when(constraints.getOrderByClause()).thenReturn(Arrays.asList(
                new OrderByField("A", OrderByField.Direction.ASC_NULLS_LAST),
                new OrderByField("B", OrderByField.Direction.DESC_NULLS_FIRST)));
        String orderBy = builder.extractOrderByClause(constraints);
        Assert.assertFalse(orderBy.toUpperCase().contains("NULLS"));
        Assert.assertEquals(
                "ORDER BY CASE WHEN \"A\" IS NULL THEN 1 ELSE 0 END, \"A\" ASC, "
                        + "CASE WHEN \"B\" IS NULL THEN 0 ELSE 1 END, \"B\" DESC",
                orderBy);
    }

    // Substrait plan for: SELECT MOD(int_col, 2) AS m FROM test_table
    // (generated with the SDK EncodedSubstraitPlanStringGenerator test table; Calcite normalizes
    //  both MOD(a, b) and the a % b operator to the MODULUS call).
    private static final String MODULUS_PROJECTION_PLAN =
            "Ch4IARIaL2Z1bmN0aW9uc19hcml0aG1ldGljLnlhbWwSFxoVCAEQARoPbW9kdWx1czppMzJfaTMyGtsEEtgECtIEOs8ECgUSAwoBFxKjBAqgBAoCCgAS/gMKCGJvb2xfY29sCgt0aW55aW50X2NvbAoMc21hbGxpbnRfY29sCgdpbnRfY29sCgpiaWdpbnRfY29sCglmbG9hdF9jb2wKCmRvdWJsZV9jb2wKCHJlYWxfY29sCgt2YXJjaGFyX2NvbAoIY2hhcl9jb2wKCmJpbmFyeV9jb2wKDXZhcmJpbmFyeV9jb2wKCGRhdGVfY29sCgh0aW1lX2NvbAoNdGltZXN0YW1wX2NvbAoLZGVjaW1hbF9jb2wKDGRlY2ltYWxfY29sMgoMZGVjaW1hbF9jb2wzCglhcnJheV9jb2wKDWludF9hcnJheV9jb2wKB21hcF9jb2wKEG1hcF93aXRoX2RlY2ltYWwKDG5lc3RlZF9hcnJheRLfAQoECgIQAgoEEgIQAgoEGgIQAgoEKgIQAgoEOgIQAgoEWgIQAgoEWgIQAgoEUgIQAgoEYgIQAgoHqgEECAEYAgoHugEECAEYAgoEagIQAgoFggECEAIKBYoBAhACCgWKAgIYAgoJwgEGCAQQEyACCgnCAQYIAhAKIAIKCcIBBggKEBMgAgoL2gEICgRiAhACGAIKC9oBCAoEKgIQAhgCChHiAQ4KBGICEAISBCoCEAIgAgoW4gETCgRiAhACEgnCAQYIAhAKIAIgAgoS2gEPCgvaAQgKBCoCEAIYAhgCGAI6GQoLdGVzdF9zY2hlbWEKCnRlc3RfdGFibGUaIBoeCAEaBCoCEAIiDBoKEggKBBICCAMiACIGGgQKAigCEgFNMgsQSioHaXN0aG11cw==";

    // Substrait plan for: SELECT int_col FROM test_table WHERE MOD(int_col, 2) = 0
    private static final String MODULUS_FILTER_PLAN =
            "Ch4IAhIaL2Z1bmN0aW9uc19hcml0aG1ldGljLnlhbWwKHggBEhovZnVuY3Rpb25zX2NvbXBhcmlzb24ueWFtbBIVGhMIARABGg1lcXVhbDphbnlfYW55EhcaFQgCEAIaD21vZHVsdXM6aTMyX2kzMhqNBRKKBQr+BDr7BAoFEgMKARcS5QQS4gQKAgoAEqMECqAECgIKABL+AwoIYm9vbF9jb2wKC3RpbnlpbnRfY29sCgxzbWFsbGludF9jb2wKB2ludF9jb2wKCmJpZ2ludF9jb2wKCWZsb2F0X2NvbAoKZG91YmxlX2NvbAoIcmVhbF9jb2wKC3ZhcmNoYXJfY29sCghjaGFyX2NvbAoKYmluYXJ5X2NvbAoNdmFyYmluYXJ5X2NvbAoIZGF0ZV9jb2wKCHRpbWVfY29sCg10aW1lc3RhbXBfY29sCgtkZWNpbWFsX2NvbAoMZGVjaW1hbF9jb2wyCgxkZWNpbWFsX2NvbDMKCWFycmF5X2NvbAoNaW50X2FycmF5X2NvbAoHbWFwX2NvbAoQbWFwX3dpdGhfZGVjaW1hbAoMbmVzdGVkX2FycmF5Et8BCgQKAhACCgQSAhACCgQaAhACCgQqAhACCgQ6AhACCgRaAhACCgRaAhACCgRSAhACCgRiAhACCgeqAQQIARgCCge6AQQIARgCCgRqAhACCgWCAQIQAgoFigECEAIKBYoCAhgCCgnCAQYIBBATIAIKCcIBBggCEAogAgoJwgEGCAoQEyACCgvaAQgKBGICEAIYAgoL2gEICgQqAhACGAIKEeIBDgoEYgIQAhIEKgIQAiACChbiARMKBGICEAISCcIBBggCEAogAiACChLaAQ8KC9oBCAoEKgIQAhgCGAIYAjoZCgt0ZXN0X3NjaGVtYQoKdGVzdF90YWJsZRo2GjQIARoECgIQAiIiGiAaHggCGgQqAhACIgwaChIICgQSAggDIgAiBhoECgIoAiIGGgQKAigAGgoSCAoEEgIIAyIAEgdJTlRfQ09MMgsQSioHaXN0aG11cw==";

    private static Schema oneColumnSchema()
    {
        return SchemaBuilder.newBuilder().addIntField("int_col").build();
    }

    /**
     * Db2 for i does not support the ANSI {@code %} modulo operator; the modulus must render as the
     * {@code MOD(x, y)} scalar function. The capability test only asserts that modulus is advertised,
     * so this drives a Substrait plan carrying a modulus expression through {@code buildSql} and
     * checks the generated SQL is valid Db2-for-i SQL.
     */
    @Test
    public void buildSql_modulusProjectionQueryPlan_rendersModFunction() throws Exception
    {
        Db2As400QueryStringBuilder builder = new Db2As400QueryStringBuilder(QUOTE_CHARACTER);
        Connection connection = Mockito.mock(Connection.class);
        PreparedStatement statement = Mockito.mock(PreparedStatement.class);
        ArgumentCaptor<String> sqlCaptor = ArgumentCaptor.forClass(String.class);
        Mockito.when(connection.prepareStatement(sqlCaptor.capture())).thenReturn(statement);
        Constraints constraints = Mockito.mock(Constraints.class);
        Mockito.when(constraints.getQueryPlan()).thenReturn(new QueryPlan("v1", MODULUS_PROJECTION_PLAN));
        Split split = Mockito.mock(Split.class);

        PreparedStatement result = builder.buildSql(connection, "", "test_schema", "test_table", oneColumnSchema(), constraints, split);

        Assert.assertNotNull(result);
        String generatedSql = sqlCaptor.getValue();
        Assert.assertTrue(generatedSql.toUpperCase().contains("MOD("), "Expected MOD() function, got: " + generatedSql);
        Assert.assertFalse(generatedSql.contains(" % "), "Db2 for i rejects the % modulo operator: " + generatedSql);
    }

    /**
     * Same as above for a modulus in a WHERE predicate, driven through the {@code Db2As400Dialect}
     * casing-filter path (the dialect returned by {@code getSqlDialect(true)}).
     */
    @Test
    public void buildSql_modulusFilterQueryPlanWithCasingFilter_rendersModFunction() throws Exception
    {
        Db2As400QueryStringBuilder builder = new Db2As400QueryStringBuilder(QUOTE_CHARACTER);
        Connection connection = Mockito.mock(Connection.class);
        PreparedStatement statement = Mockito.mock(PreparedStatement.class);
        ArgumentCaptor<String> sqlCaptor = ArgumentCaptor.forClass(String.class);
        Mockito.when(connection.prepareStatement(sqlCaptor.capture())).thenReturn(statement);
        Constraints constraints = Mockito.mock(Constraints.class);
        Mockito.when(constraints.getQueryPlan()).thenReturn(new QueryPlan("v1", MODULUS_FILTER_PLAN));
        Split split = Mockito.mock(Split.class);
        Mockito.when(split.getProperty(EnvironmentConstants.CATALOG_CASING_FILTER)).thenReturn(EnvironmentConstants.UPPERCASE_ONLY);

        PreparedStatement result = builder.buildSql(connection, "", "test_schema", "test_table", oneColumnSchema(), constraints, split);

        Assert.assertNotNull(result);
        String generatedSql = sqlCaptor.getValue();
        Assert.assertTrue(generatedSql.toUpperCase().contains("MOD("), "Expected MOD() function, got: " + generatedSql);
        Assert.assertFalse(generatedSql.contains(" % "), "Db2 for i rejects the % modulo operator: " + generatedSql);
    }

    @Test
    public void getPartitionWhereClauses_separatorInColumnName_quotesWholeColumnName()
    {
        Db2As400QueryStringBuilder builder = new Db2As400QueryStringBuilder(QUOTE_CHARACTER);
        Split split = Mockito.mock(Split.class);
        Mockito.when(split.getProperty(Mockito.eq("partition_number"))).thenReturn("PART0003");
        Mockito.when(split.getProperty(Mockito.eq("PARTITIONING_COLUMN"))).thenReturn("LEGACY:::ORDER DATE");
        Assert.assertEquals(List.of(" DATAPARTITIONNUM(\"LEGACY:::ORDER DATE\") = PART0003"), builder.getPartitionWhereClauses(split));
    }

    @Test
    public void getPartitionWhereClauses_nonNameValue_isRejected()
    {
        for (String bad : new String[] {"A B", "A\"B", "A)B", "A,B", "A=B", "A.B", "A/B", ""}) {
            Db2As400QueryStringBuilder builder = new Db2As400QueryStringBuilder(QUOTE_CHARACTER);
            Split split = Mockito.mock(Split.class);
            Mockito.when(split.getProperty(Mockito.eq("partition_number"))).thenReturn(bad);
            Mockito.when(split.getProperty(Mockito.eq("PARTITIONING_COLUMN"))).thenReturn("PC");
            Assert.assertThrows(AthenaConnectorException.class, () -> builder.getPartitionWhereClauses(split));
        }
    }

    @Test
    public void buildSql_queryPlanPath_nonNameValue_isRejectedBeforePrepare() throws Exception
    {
        Connection connection = Mockito.mock(Connection.class);
        Split split = Mockito.mock(Split.class);
        Mockito.when(split.getProperty(Mockito.eq("partition_number"))).thenReturn("A B");
        Mockito.when(split.getProperty(Mockito.eq("PARTITIONING_COLUMN"))).thenReturn("PC");
        // The query-plan path wraps the failure in a RuntimeException.
        RuntimeException e = Assert.expectThrows(RuntimeException.class,
                () -> newBuilder().buildSql(connection, null, "test_schema", "test_table", ARROW_SCHEMA, queryPlanConstraints(), split));
        Assert.assertTrue(e.getCause() instanceof AthenaConnectorException, String.valueOf(e.getCause()));
        Mockito.verify(connection, Mockito.never()).prepareStatement(Mockito.anyString());
    }

    @Test
    public void buildSql_queryPlanPath_separatorInColumnName_quotesWholeColumnName() throws Exception
    {
        Connection connection = Mockito.mock(Connection.class);
        Mockito.when(connection.prepareStatement(Mockito.anyString())).thenReturn(Mockito.mock(PreparedStatement.class));
        Split split = Mockito.mock(Split.class);
        Mockito.when(split.getProperty(Mockito.eq("partition_number"))).thenReturn("PART0003");
        Mockito.when(split.getProperty(Mockito.eq("PARTITIONING_COLUMN"))).thenReturn("LEGACY:::ORDER DATE");

        newBuilder().buildSql(connection, null, "test_schema", "test_table", ARROW_SCHEMA, queryPlanConstraints(), split);

        ArgumentCaptor<String> sql = ArgumentCaptor.forClass(String.class);
        Mockito.verify(connection).prepareStatement(sql.capture());
        Assert.assertTrue(sql.getValue().endsWith("DATAPARTITIONNUM(\"LEGACY:::ORDER DATE\") = PART0003"), sql.getValue());
    }

    private static final Schema ARROW_SCHEMA = SchemaBuilder.newBuilder()
            .addField(FieldBuilder.newBuilder("int_col", Types.MinorType.INT.getType()).build()).build();

    /** A Substrait plan for "SELECT int_col FROM test_table WHERE int_col > 1", as the engine would send it. */
    private static Constraints queryPlanConstraints() throws Exception
    {
        AbstractTable table = new AbstractTable()
        {
            @Override
            public RelDataType getRowType(RelDataTypeFactory factory)
            {
                return factory.createStructType(Collections.singletonList(Pair.of("int_col", factory.createSqlType(SqlTypeName.INTEGER))));
            }
        };
        CalciteSchema rootSchema = CalciteSchema.createRootSchema(false);
        rootSchema.add("test_schema", new SubstraitSchema(Map.of("test_table", table)));
        CalciteCatalogReader catalog = new CalciteCatalogReader(rootSchema, List.of("test_schema"),
                new SqlTypeFactoryImpl(AnsiSqlDialect.DEFAULT.getTypeSystem()),
                CalciteConnectionConfig.DEFAULT.set(CalciteConnectionProperty.CASE_SENSITIVE, Boolean.FALSE.toString()));
        Plan plan = new PlanProtoConverter().toProto(new SqlToSubstrait().convert("SELECT int_col FROM test_table WHERE int_col > 1", catalog));

        QueryPlan queryPlan = Mockito.mock(QueryPlan.class);
        Mockito.when(queryPlan.getSubstraitPlan()).thenReturn(Base64.getEncoder().encodeToString(plan.toByteArray()));
        Constraints constraints = Mockito.mock(Constraints.class);
        Mockito.when(constraints.getQueryPlan()).thenReturn(queryPlan);
        return constraints;
    }

    private static Db2As400QueryStringBuilder newBuilder()
    {
        return new Db2As400QueryStringBuilder(QUOTE_CHARACTER);
    }
}
