/*-
 * #%L
 * athena-snowflake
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
package com.amazonaws.athena.connectors.snowflake;

import com.amazonaws.athena.connector.lambda.domain.Split;
import com.amazonaws.athena.connector.lambda.domain.TableName;
import com.amazonaws.athena.connector.lambda.domain.predicate.Constraints;
import com.amazonaws.athena.connectors.jdbc.manager.FederationExpressionParser;
import com.amazonaws.athena.connectors.jdbc.manager.JdbcSplitQueryBuilder;
import com.amazonaws.athena.connectors.jdbc.manager.TypeAndValue;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Strings;
import org.apache.arrow.vector.types.Types;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.calcite.sql.SqlDialect;
import org.apache.calcite.sql.dialect.SnowflakeSqlDialect;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.SQLException;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static com.amazonaws.athena.connectors.snowflake.SnowflakeConstants.BLOCK_PARTITION_COLUMN_NAME;
import static com.amazonaws.athena.connectors.snowflake.SnowflakeConstants.DOUBLE_QUOTE_CHAR;
import static com.amazonaws.athena.connectors.snowflake.SnowflakeConstants.SINGLE_QUOTE_CHAR;

/**
 * Extends {@link JdbcSplitQueryBuilder} and implements MySql specific SQL clauses for split.
 *
 * MySql provides named partitions which can be used in a FROM clause.
 */
public class SnowflakeQueryStringBuilder
        extends JdbcSplitQueryBuilder
{
    private static final Logger LOGGER = LoggerFactory.getLogger(SnowflakeQueryStringBuilder.class);

    public SnowflakeQueryStringBuilder(final String quoteCharacters, final FederationExpressionParser federationExpressionParser)
    {
        super(quoteCharacters, federationExpressionParser);
    }

    @Override
    protected String getFromClauseWithSplit(String catalog, String schema, String table, Split split)
    {
        StringBuilder tableName = new StringBuilder();
        if (!Strings.isNullOrEmpty(schema)) {
            tableName.append(quote(schema)).append('.');
        }
        tableName.append(quote(table));
        return String.format(" FROM %s ", tableName);
    }

    @Override
    protected List<String> getPartitionWhereClauses(Split split)
    {
        return Collections.emptyList();
    }

    public String getBaseExportSQLString(
            final String catalog,
            final String schema,
            final String table,
            final Schema tableSchema,
            final Constraints constraints)
            throws SQLException
    {
        String columnNames = tableSchema.getFields().stream()
                .map(Field::getName)
                .filter(name -> !name.equalsIgnoreCase(BLOCK_PARTITION_COLUMN_NAME))
                .map(this::quote)
                .collect(Collectors.joining(", "));

        // We compute the base Export SQL String at GetSplit stage, at the time we don't have column projection hence getting everything.
        if (columnNames.isEmpty()) {
            columnNames = "*";
        }

        List<TypeAndValue> accumulator = new ArrayList<>();
        String sqlBaseString = this.buildSQLStringLiteral(catalog, schema, table, tableSchema, constraints, new Split(null, null, Map.of()), columnNames, accumulator);

        sqlBaseString = expandSql(sqlBaseString, accumulator);
        LOGGER.info("Expanded Generated SQL : {}", sqlBaseString);
        return sqlBaseString;
    }

    @VisibleForTesting
    String expandSql(String sql, List<TypeAndValue> accumulator)
    {
        if (Strings.isNullOrEmpty(sql)) {
            return null;
        }
        
        for (TypeAndValue typeAndValue : accumulator) {
            String sqlLiteral;
            
            if (typeAndValue.getValue() == null) {
                sqlLiteral = "NULL";
            }
            else {
                Types.MinorType minorType = Types.getMinorTypeForArrowType(typeAndValue.getType());
                
                switch (minorType) {
                    case DATEDAY:
                        long days = ((Number) typeAndValue.getValue()).longValue();
                        sqlLiteral = "DATE " + singleQuote(LocalDate.ofEpochDay(days).format(DateTimeFormatter.ofPattern("yyyy-MM-dd")));
                        break;
                    case DATEMILLI:
                        long millis = ((Number) typeAndValue.getValue()).longValue();
                        sqlLiteral = "TIMESTAMP " + singleQuote(java.time.Instant.ofEpochMilli(millis).toString());
                        break;
                    case TIMESTAMPMILLITZ:
                    case TIMESTAMPMICROTZ:
                        if (typeAndValue.getValue() instanceof java.sql.Timestamp) {
                            sqlLiteral = "TIMESTAMP " + singleQuote(typeAndValue.getValue().toString());
                        }
                        else {
                            long tsMillis = ((Number) typeAndValue.getValue()).longValue();
                            sqlLiteral = "TIMESTAMP " + singleQuote(java.time.Instant.ofEpochMilli(tsMillis).toString());
                        }
                        break;
                    case INT:
                    case SMALLINT:
                    case TINYINT:
                    case BIGINT:
                    case FLOAT4:
                    case FLOAT8:
                    case DECIMAL:
                        sqlLiteral = typeAndValue.getValue().toString();
                        break;
                    default:
                        sqlLiteral = singleQuote(typeAndValue.getValue().toString());
                        break;
                }
            }
            
            sql = sql.replaceFirst("\\?", sqlLiteral);
        }
        return sql;
    }

    @Override
    protected String quote(String name)
    {
        name = name.replace(DOUBLE_QUOTE_CHAR, DOUBLE_QUOTE_CHAR + DOUBLE_QUOTE_CHAR);
        return DOUBLE_QUOTE_CHAR + name + DOUBLE_QUOTE_CHAR;
    }

    protected String qualifiedTableName(TableName tableName)
    {
        return quote(tableName.getSchemaName()) + "." + quote(tableName.getTableName());
    }

    protected String singleQuote(String name)
    {
        name = name.replace(SINGLE_QUOTE_CHAR, SINGLE_QUOTE_CHAR + SINGLE_QUOTE_CHAR);
        return SINGLE_QUOTE_CHAR + name + SINGLE_QUOTE_CHAR;
    }

    @Override
    protected String appendLimitOffset(Split split)
    {
        if (split == null) {
            return "";
        }
        // Read the partition value by its known key rather than an arbitrary map entry.
        // The split may carry additional properties (e.g. CATALOG_CASING_FILTER), and Split
        // backs its properties with a HashMap, so keySet().iterator().next() is not guaranteed
        // to return the partition entry. Selecting the wrong value would fail the format check
        // below, drop the ORDER BY/LIMIT/OFFSET scoping, and duplicate the result set per split.
        String partitionVal = split.getProperty(BLOCK_PARTITION_COLUMN_NAME);
        // Expected format: partition-primary-<PRIMARYKEY>-limit-<LIMIT>-offset-<OFFSET>
        // Use marker-based parsing to handle primary keys that may contain dashes
        if (partitionVal == null || !partitionVal.contains("-primary-") || !partitionVal.contains("-limit-") || !partitionVal.contains("-offset-")) {
            return "";
        }

        int primaryStart = partitionVal.indexOf("-primary-") + "-primary-".length();
        int limitMarker = partitionVal.lastIndexOf("-limit-");
        int offsetMarker = partitionVal.lastIndexOf("-offset-");

        if (primaryStart > limitMarker || limitMarker > offsetMarker) {
            LOGGER.warn("Malformed partition value: {}", partitionVal);
            return "";
        }

        String primaryKey = partitionVal.substring(primaryStart, limitMarker);
        String xLimit = partitionVal.substring(limitMarker + "-limit-".length(), offsetMarker);
        String xOffset = partitionVal.substring(offsetMarker + "-offset-".length());

        // if no primary key, single split only
        if (primaryKey.isEmpty()) {
            return "";
        }

        // Validate limit and offset are numeric to prevent injection
        if (!xLimit.matches("\\d+") || !xOffset.matches("\\d+")) {
            LOGGER.warn("Non-numeric limit/offset in partition value: limit={}, offset={}", xLimit, xOffset);
            return "";
        }

        // Primary key is already quoted from getPrimaryKey() (e.g., "\"col1\",\"col2\"")
        // so it is safe to use directly in ORDER BY
        return "ORDER BY " + primaryKey + " " + appendLimitOffsetWithValue(xLimit, xOffset);
    }

    @Override
    protected SqlDialect getSqlDialect()
    {
       return SnowflakeSqlDialect.DEFAULT;
    }
    
    @Override
    protected SqlDialect getSqlDialect(boolean catalogCasingFilterUpperCase)
    {
        return new SnowflakeDialect(catalogCasingFilterUpperCase);
    }
}
