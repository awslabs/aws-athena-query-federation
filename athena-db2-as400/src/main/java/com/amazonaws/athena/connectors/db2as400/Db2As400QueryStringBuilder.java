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

import com.amazonaws.athena.connector.lambda.domain.Split;
import com.amazonaws.athena.connector.lambda.domain.predicate.Constraints;
import com.amazonaws.athena.connector.lambda.domain.predicate.OrderByField;
import com.amazonaws.athena.connector.lambda.exceptions.AthenaConnectorException;
import com.amazonaws.athena.connectors.jdbc.manager.JdbcSplitQueryBuilder;
import com.google.common.base.Strings;
import org.apache.calcite.sql.SqlDialect;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.services.glue.model.ErrorDetails;
import software.amazon.awssdk.services.glue.model.FederationSourceErrorCode;

import java.util.Collections;
import java.util.List;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

public class Db2As400QueryStringBuilder extends JdbcSplitQueryBuilder
{
    private static final Logger LOGGER = LoggerFactory.getLogger(Db2As400QueryStringBuilder.class);
    // Plain (undelimited) Db2 for i names: letters, digits, underscore, $, #, @. Excludes quotes, spaces, parentheses and operators.
    private static final Pattern PLAIN_NAME = Pattern.compile("[A-Za-z0-9_$#@]{1,128}");
    public Db2As400QueryStringBuilder(String quoteCharacters)
    {
        super(quoteCharacters);
    }

    /**
     * Formatting SQL query statement. Adding period (.) after catalog and schema name
     * and FROM before table name.
     *
     * @param catalog
     * @param schema
     * @param table
     * @param split
     * @return
     */
    @Override
    protected String getFromClauseWithSplit(String catalog, String schema, String table, Split split)
    {
        StringBuilder tableName = new StringBuilder();
        if (!Strings.isNullOrEmpty(catalog)) {
            tableName.append(quote(catalog)).append('.');
        }
        if (!Strings.isNullOrEmpty(schema)) {
            tableName.append(validatePlainName(schema, "schema")).append('.');
        }
        tableName.append(validatePlainName(table, "table"));
        return String.format(" FROM %s ", tableName);
    }

    /**
     * Creates partition framing clause by taking information from split property.
     *
     * @param split
     * @return
     */
    @Override
    protected List<String> getPartitionWhereClauses(Split split)
    {
        String column = split.getProperty(Db2As400MetadataHandler.PARTITIONING_COLUMN);
        if (column != null) {
            LOGGER.debug("Fetching data using Partition");
            //example query: select * from EMP_TABLE WHERE DATAPARTITIONNUM("EMP_NO") = 0
            return Collections.singletonList(" DATAPARTITIONNUM(" + quote(column) + ") = " + validatePartitionValue(split.getProperty(Db2As400MetadataHandler.PARTITION_NUMBER)));
        }
        else {
            LOGGER.debug("Fetching data without Partition");
        }
        return Collections.emptyList();
    }

    @Override
    protected SqlDialect getSqlDialect()
    {
        return Db2As400Dialect.DEFAULT;
    }

    @Override
    protected SqlDialect getSqlDialect(boolean catalogCasingFilterUpperCase)
    {
        return new Db2As400Dialect(catalogCasingFilterUpperCase);
    }

    /**
     * Db2 for i rejects the ANSI {@code NULLS FIRST}/{@code NULLS LAST} keyword (SQL0199), so emulate the
     * requested null ordering with a {@code CASE ... IS NULL} companion sort key instead of the keyword.
     *
     * @param constraints constraints carrying the order-by clause to push down.
     * @return an {@code ORDER BY} clause valid on Db2 for i, or an empty string when there is no order-by.
     */
    @Override
    protected String extractOrderByClause(Constraints constraints)
    {
        List<OrderByField> orderByClause = constraints.getOrderByClause();
        if (orderByClause == null || orderByClause.size() == 0) {
            return "";
        }
        return "ORDER BY " + orderByClause.stream()
                .map(orderByField -> {
                    String column = quote(orderByField.getColumnName());
                    String ordering = orderByField.getDirection().isAscending() ? "ASC" : "DESC";
                    String nullsKey = orderByField.getDirection().isNullsFirst()
                            ? "CASE WHEN " + column + " IS NULL THEN 0 ELSE 1 END"
                            : "CASE WHEN " + column + " IS NULL THEN 1 ELSE 0 END";
                    return nullsKey + ", " + column + " " + ordering;
                })
                .collect(Collectors.joining(", "));
    }

    /**
     * The partition value is written into the SQL text unquoted. On IBM i it is a partition name, not an integer, so
     * only plain names are accepted and anything else is rejected, which keeps the emitted SQL unchanged for valid names.
     */
    private static String validatePartitionValue(String partitionValue)
    {
        return validatePlainName(partitionValue, "partition value");
    }

    /**
     * Schema and table names are written into the FROM clause unquoted (quoting would make name resolution case-sensitive),
     * so only plain names are accepted and anything else is rejected before any SQL is built.
     */
    private static String validatePlainName(String name, String what)
    {
        if (name == null || !PLAIN_NAME.matcher(name).matches()) {
            throw new AthenaConnectorException("Invalid " + what + ": expected a plain name",
                    ErrorDetails.builder().errorCode(FederationSourceErrorCode.INVALID_INPUT_EXCEPTION.toString()).build());
        }
        return name;
    }
}
