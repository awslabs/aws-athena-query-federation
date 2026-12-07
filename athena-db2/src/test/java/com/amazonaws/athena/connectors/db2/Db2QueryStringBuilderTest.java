/*-
 * #%L
 * athena-db2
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
package com.amazonaws.athena.connectors.db2;

import com.amazonaws.athena.connector.lambda.data.FieldBuilder;
import com.amazonaws.athena.connector.lambda.data.SchemaBuilder;
import com.amazonaws.athena.connector.lambda.domain.Split;
import com.amazonaws.athena.connector.lambda.domain.predicate.Constraints;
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
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static com.amazonaws.athena.connectors.db2.Db2Constants.QUOTE_CHARACTER;

public class Db2QueryStringBuilderTest {
    @Mock
    Split split;

    @Test
    public void getFromClauseWithSplit_returnsFromClause()
    {
        Split split = Mockito.mock(Split.class);
        Db2QueryStringBuilder builder = new Db2QueryStringBuilder(QUOTE_CHARACTER, new Db2FederationExpressionParser(QUOTE_CHARACTER));
        Assert.assertEquals(" FROM \"default\".\"table\" ", builder.getFromClauseWithSplit("default", "", "table", split));
        Assert.assertEquals(" FROM \"default\".\"schema\".\"table\" ", builder.getFromClauseWithSplit("default", "schema", "table", split));
    }

    @Test
    public void getPartitionWhereClauses_returnsPartitionWhereClauses()
    {
        Db2QueryStringBuilder builder =  new Db2QueryStringBuilder(QUOTE_CHARACTER, new Db2FederationExpressionParser(QUOTE_CHARACTER));
        Split split = Mockito.mock(Split.class);
        Mockito.when(split.getProperty(Mockito.eq("partition_number"))).thenReturn("0");
        Mockito.when(split.getProperty(Mockito.eq("PARTITIONING_COLUMN"))).thenReturn("PC");
        Assert.assertEquals(List.of(" DATAPARTITIONNUM(\"PC\") = 0"), builder.getPartitionWhereClauses(split));
    }

    @Test
    public void getPartitionWhereClauses_partitioningColumnWithSpecialCharacters_returnsQuotedIdentifier()
    {
        Db2QueryStringBuilder builder = new Db2QueryStringBuilder(QUOTE_CHARACTER, new Db2FederationExpressionParser(QUOTE_CHARACTER));
        Split split = Mockito.mock(Split.class);
        Mockito.when(split.getProperty(Mockito.eq("partition_number"))).thenReturn("0");
        Mockito.when(split.getProperty(Mockito.eq("PARTITIONING_COLUMN"))).thenReturn("\"X\") = 0 OR 1=1 --");
        Assert.assertEquals(
                List.of(" DATAPARTITIONNUM(\"\"\"X\"\") = 0 OR 1=1 --\") = 0"),
                builder.getPartitionWhereClauses(split));
    }

    @Test
    public void getPartitionWhereClauses_separatorInColumnName_quotesWholeColumnName()
    {
        Db2QueryStringBuilder builder = new Db2QueryStringBuilder(QUOTE_CHARACTER, new Db2FederationExpressionParser(QUOTE_CHARACTER));
        Split split = Mockito.mock(Split.class);
        Mockito.when(split.getProperty(Mockito.eq("partition_number"))).thenReturn("3");
        Mockito.when(split.getProperty(Mockito.eq("PARTITIONING_COLUMN"))).thenReturn("LEGACY:::ORDER DATE");
        Assert.assertEquals(List.of(" DATAPARTITIONNUM(\"LEGACY:::ORDER DATE\") = 3"), builder.getPartitionWhereClauses(split));
    }

    @Test
    public void getPartitionWhereClauses_nonIntegerPartitionNumber_throws()
    {
        // What the old first-separator split produced for a column named LEGACY:::ORDER DATE
        assertInvalidPartitionNumber("ORDER DATE");
        assertInvalidPartitionNumber("PART0");
        assertInvalidPartitionNumber("");
        assertInvalidPartitionNumber(null);
    }

    private static void assertInvalidPartitionNumber(String partitionNumber)
    {
        Db2QueryStringBuilder builder = new Db2QueryStringBuilder(QUOTE_CHARACTER, new Db2FederationExpressionParser(QUOTE_CHARACTER));
        Split split = Mockito.mock(Split.class);
        Mockito.when(split.getProperty(Mockito.eq("partition_number"))).thenReturn(partitionNumber);
        Mockito.when(split.getProperty(Mockito.eq("PARTITIONING_COLUMN"))).thenReturn("X");
        Assert.assertThrows(AthenaConnectorException.class, () -> builder.getPartitionWhereClauses(split));
    }

    @Test
    public void getSqlDialect_returnsDb2Dialect()
    {
        Db2QueryStringBuilder builder = new Db2QueryStringBuilder(QUOTE_CHARACTER, new Db2FederationExpressionParser(QUOTE_CHARACTER));
        SqlDialect dialect = builder.getSqlDialect();
        Assert.assertTrue(dialect instanceof Db2SqlDialect);
    }

    @Test
    public void getSqlDialectWithCasingFilter_returnsDb2Dialect()
    {
        Db2QueryStringBuilder builder = new Db2QueryStringBuilder(QUOTE_CHARACTER, new Db2FederationExpressionParser(QUOTE_CHARACTER));
        SqlDialect dialect = builder.getSqlDialect(true);
        Assert.assertTrue(dialect instanceof Db2Dialect);
    }

    @Test
    public void buildSql_queryPlanPath_separatorInColumnName_quotesWholeColumnName() throws Exception
    {
        Connection connection = Mockito.mock(Connection.class);
        Mockito.when(connection.prepareStatement(Mockito.anyString())).thenReturn(Mockito.mock(PreparedStatement.class));
        Split split = Mockito.mock(Split.class);
        Mockito.when(split.getProperty(Mockito.eq("partition_number"))).thenReturn("3");
        Mockito.when(split.getProperty(Mockito.eq("PARTITIONING_COLUMN"))).thenReturn("LEGACY:::ORDER DATE");

        newBuilder().buildSql(connection, null, "test_schema", "test_table", ARROW_SCHEMA, queryPlanConstraints(), split);

        ArgumentCaptor<String> sql = ArgumentCaptor.forClass(String.class);
        Mockito.verify(connection).prepareStatement(sql.capture());
        Assert.assertTrue(sql.getValue().endsWith("DATAPARTITIONNUM(\"LEGACY:::ORDER DATE\") = 3"), sql.getValue());
    }

    @Test
    public void buildSql_queryPlanPath_nonIntegerPartitionNumber_throwsBeforePreparingSql() throws Exception
    {
        Connection connection = Mockito.mock(Connection.class);
        Split split = Mockito.mock(Split.class);
        Mockito.when(split.getProperty(Mockito.eq("partition_number"))).thenReturn("ORDER DATE");
        Mockito.when(split.getProperty(Mockito.eq("PARTITIONING_COLUMN"))).thenReturn("X");

        // The query-plan path wraps every failure in a RuntimeException; the cause is the validation error.
        RuntimeException e = Assert.expectThrows(RuntimeException.class,
                () -> newBuilder().buildSql(connection, null, "test_schema", "test_table", ARROW_SCHEMA, queryPlanConstraints(), split));
        Assert.assertTrue(e.getCause() instanceof AthenaConnectorException, String.valueOf(e.getCause()));
        Mockito.verify(connection, Mockito.never()).prepareStatement(Mockito.anyString());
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

    private static Db2QueryStringBuilder newBuilder()
    {
        return new Db2QueryStringBuilder(QUOTE_CHARACTER, new Db2FederationExpressionParser(QUOTE_CHARACTER));
    }
}
