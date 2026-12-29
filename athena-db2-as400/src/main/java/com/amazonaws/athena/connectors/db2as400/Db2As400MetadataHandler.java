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

import com.amazonaws.athena.connector.lambda.QueryStatusChecker;
import com.amazonaws.athena.connector.lambda.connection.EnvironmentConstants;
import com.amazonaws.athena.connector.lambda.data.Block;
import com.amazonaws.athena.connector.lambda.data.BlockAllocator;
import com.amazonaws.athena.connector.lambda.data.BlockWriter;
import com.amazonaws.athena.connector.lambda.data.FieldBuilder;
import com.amazonaws.athena.connector.lambda.data.SchemaBuilder;
import com.amazonaws.athena.connector.lambda.data.SupportedTypes;
import com.amazonaws.athena.connector.lambda.domain.Split;
import com.amazonaws.athena.connector.lambda.domain.TableName;
import com.amazonaws.athena.connector.lambda.domain.predicate.functions.StandardFunctions;
import com.amazonaws.athena.connector.lambda.domain.spill.SpillLocation;
import com.amazonaws.athena.connector.lambda.metadata.GetDataSourceCapabilitiesRequest;
import com.amazonaws.athena.connector.lambda.metadata.GetDataSourceCapabilitiesResponse;
import com.amazonaws.athena.connector.lambda.metadata.GetSplitsRequest;
import com.amazonaws.athena.connector.lambda.metadata.GetSplitsResponse;
import com.amazonaws.athena.connector.lambda.metadata.GetTableLayoutRequest;
import com.amazonaws.athena.connector.lambda.metadata.ListSchemasRequest;
import com.amazonaws.athena.connector.lambda.metadata.ListSchemasResponse;
import com.amazonaws.athena.connector.lambda.metadata.ListTablesRequest;
import com.amazonaws.athena.connector.lambda.metadata.ListTablesResponse;
import com.amazonaws.athena.connector.lambda.metadata.optimizations.DataSourceOptimizations;
import com.amazonaws.athena.connector.lambda.metadata.optimizations.OptimizationSubType;
import com.amazonaws.athena.connector.lambda.metadata.optimizations.pushdown.ComplexExpressionPushdownSubType;
import com.amazonaws.athena.connector.lambda.metadata.optimizations.pushdown.FilterPushdownSubType;
import com.amazonaws.athena.connector.lambda.metadata.optimizations.pushdown.LimitPushdownSubType;
import com.amazonaws.athena.connector.lambda.metadata.optimizations.pushdown.TopNPushdownSubType;
import com.amazonaws.athena.connectors.jdbc.connection.DatabaseConnectionConfig;
import com.amazonaws.athena.connectors.jdbc.connection.DatabaseConnectionInfo;
import com.amazonaws.athena.connectors.jdbc.connection.GenericJdbcConnectionFactory;
import com.amazonaws.athena.connectors.jdbc.connection.JdbcConnectionFactory;
import com.amazonaws.athena.connectors.jdbc.manager.JDBCUtil;
import com.amazonaws.athena.connectors.jdbc.manager.JdbcArrowTypeConverter;
import com.amazonaws.athena.connectors.jdbc.manager.JdbcMetadataHandler;
import com.amazonaws.athena.connectors.jdbc.manager.PreparedStatementBuilder;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import org.apache.arrow.vector.complex.reader.FieldReader;
import org.apache.arrow.vector.types.Types;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.awscore.AwsRequestOverrideConfiguration;
import software.amazon.awssdk.services.athena.AthenaClient;
import software.amazon.awssdk.services.secretsmanager.SecretsManagerClient;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

public class Db2As400MetadataHandler extends JdbcMetadataHandler
{
    private static final Logger LOGGER = LoggerFactory.getLogger(Db2As400MetadataHandler.class);
    static final String PARTITION_NUMBER = "partition_number";
    static final String PARTITIONING_COLUMN = "PARTITIONING_COLUMN";
    static final String PARTITION_INFO_SEPARATOR = ":::";
    /**
     * DB2 has max number of partition 32,000
     */
    private static final int MAX_SPLITS_PER_REQUEST = 32000;

    /**
     * Instantiates handler to be used by Lambda function directly.
     * <p>
     * Recommend using {@link Db2As400MuxCompositeHandler} instead.
     */
    public Db2As400MetadataHandler(java.util.Map<String, String> configOptions)
    {
        this(JDBCUtil.getSingleDatabaseConfigFromEnv(Db2As400Constants.NAME, configOptions), configOptions);
    }

    /**
     * TO be used by Mux.
     *
     * @param databaseConnectionConfig
     */
    public Db2As400MetadataHandler(DatabaseConnectionConfig databaseConnectionConfig, java.util.Map<String, String> configOptions)
    {
        this(databaseConnectionConfig, new GenericJdbcConnectionFactory(databaseConnectionConfig, null, new DatabaseConnectionInfo(Db2As400Constants.DRIVER_CLASS, Db2As400Constants.DEFAULT_PORT)), configOptions);
    }

    /**
     * To be used by Mux.
     *
     * @param databaseConnectionConfig
     * @param jdbcConnectionFactory
     */
    public Db2As400MetadataHandler(
            DatabaseConnectionConfig databaseConnectionConfig,
            JdbcConnectionFactory jdbcConnectionFactory,
            java.util.Map<String, String> configOptions)
    {
        super(databaseConnectionConfig, jdbcConnectionFactory, configOptions);
    }

    @VisibleForTesting
    protected Db2As400MetadataHandler(
            DatabaseConnectionConfig databaseConnectionConfig,
            SecretsManagerClient secretsManager,
            AthenaClient athena,
            JdbcConnectionFactory jdbcConnectionFactory,
            java.util.Map<String, String> configOptions)
    {
        super(databaseConnectionConfig, secretsManager, athena, jdbcConnectionFactory, configOptions);
    }

    @Override
    public GetDataSourceCapabilitiesResponse doGetDataSourceCapabilities(BlockAllocator allocator, GetDataSourceCapabilitiesRequest request)
    {
        // NULLIF is excluded because it is not rendered in a Db2 for i compatible form.
        Set<StandardFunctions> unsupportedFunctions = ImmutableSet.of(StandardFunctions.NULLIF_FUNCTION_NAME);
        ImmutableMap.Builder<String, List<OptimizationSubType>> capabilities = ImmutableMap.builder();
        capabilities.put(DataSourceOptimizations.SUPPORTS_FILTER_PUSHDOWN.withSupportedSubTypes(
                FilterPushdownSubType.SORTED_RANGE_SET, FilterPushdownSubType.NULLABLE_COMPARISON
        ));
        capabilities.put(DataSourceOptimizations.SUPPORTS_COMPLEX_EXPRESSION_PUSHDOWN.withSupportedSubTypes(
                ComplexExpressionPushdownSubType.SUPPORTED_FUNCTION_EXPRESSION_TYPES
                        .withSubTypeProperties(Arrays.stream(StandardFunctions.values())
                                .filter(values -> !unsupportedFunctions.contains(values))
                                .map(standardFunctions -> standardFunctions.getFunctionName().getFunctionName())
                                .toArray(String[]::new))
        ));
        capabilities.put(DataSourceOptimizations.SUPPORTS_TOP_N_PUSHDOWN.withSupportedSubTypes(
                TopNPushdownSubType.SUPPORTS_ORDER_BY
        ));
        capabilities.put(DataSourceOptimizations.SUPPORTS_LIMIT_PUSHDOWN.withSupportedSubTypes(
                LimitPushdownSubType.INTEGER_CONSTANT
        ));

        jdbcQueryPassthrough.addQueryPassthroughCapabilityIfEnabled(capabilities, configOptions);
        return new GetDataSourceCapabilitiesResponse(request.getCatalogName(), capabilities.build());
    }
    /**
     * Overridden this method to fetch only user defined schema(s) in Athena Data window.
     *
     * @param blockAllocator
     * @param listSchemasRequest
     * @return
     */
    @Override
    public ListSchemasResponse doListSchemaNames(final BlockAllocator blockAllocator, final ListSchemasRequest listSchemasRequest) throws Exception
    {
        try (Connection connection = getJdbcConnectionFactory().getConnection(getCredentialProvider(getRequestOverrideConfig(listSchemasRequest)))) {
            LOGGER.info("{}: List schema names for Catalog {}", listSchemasRequest.getQueryId(), listSchemasRequest.getCatalogName());
            return new ListSchemasResponse(listSchemasRequest.getCatalogName(), getSchemaList(connection, Db2As400Constants.QRY_TO_LIST_SCHEMAS));
        }
    }

    /**
     * Overridden this method to fetch table(s) for selected schema in Athena Data window.
     *
     * @param blockAllocator
     * @param listTablesRequest
     * @return
     */
    @Override
    public ListTablesResponse doListTables(final BlockAllocator blockAllocator, final ListTablesRequest listTablesRequest) throws Exception
    {
        try (Connection connection = getJdbcConnectionFactory().getConnection(getCredentialProvider(getRequestOverrideConfig(listTablesRequest)))) {
            LOGGER.info("{}: List table names for Catalog {}, Schema {}", listTablesRequest.getQueryId(), listTablesRequest.getCatalogName(), listTablesRequest.getSchemaName());
            List<String> tableNames = getTableList(connection, Db2As400Constants.QRY_TO_LIST_TABLES_AND_VIEWS, listTablesRequest.getSchemaName());
            List<TableName> tables = tableNames.stream().map(tableName -> new TableName(listTablesRequest.getSchemaName(), tableName)).collect(Collectors.toList());
            return new ListTablesResponse(listTablesRequest.getCatalogName(), tables, null);
        }
    }

    /**
     * Creates Schema object with arrow compatible filed to frame the partition.
     *
     * @param catalogName Athena provided catalog name.
     * @return
     */
    @Override
    public Schema getPartitionSchema(String catalogName)
    {
        SchemaBuilder schemaBuilder = SchemaBuilder.newBuilder()
                .addField(PARTITION_NUMBER, Types.MinorType.VARCHAR.getType());
        return schemaBuilder.build();
    }

    /**
     * A partition is represented by a partition column(s) of type varchar. In case of Db2 connector, partitions are created using below organization schemes.
     * - Distribute by Hash
     * - Partition by range
     * - Organize by dimensions
     * The partition details such as no. of partitions, column name are fetched from the Db2 metadata table(s). A custom query is then used to get the partition.
     * Based upon the number of distinct partitions received, the splits are being created.
     *
     * @param blockWriter
     * @param getTableLayoutRequest
     * @param queryStatusChecker
     * @throws Exception
     */
    @Override
    public void getPartitions(BlockWriter blockWriter, GetTableLayoutRequest getTableLayoutRequest,
                              QueryStatusChecker queryStatusChecker) throws Exception
    {
        LOGGER.info("{}: Schema {}, table {}", getTableLayoutRequest.getQueryId(), getTableLayoutRequest.getTableName().getSchemaName(),
                getTableLayoutRequest.getTableName().getTableName());

        List<String> parameters = Arrays.asList(getTableLayoutRequest.getTableName().getSchemaName(), getTableLayoutRequest.getTableName().getTableName());
        try (Connection connection = getJdbcConnectionFactory().getConnection(getCredentialProvider(getRequestOverrideConfig(getTableLayoutRequest)));
             PreparedStatement preparedStatement = new PreparedStatementBuilder().withConnection(connection).withQuery(Db2As400Constants.PARTITION_QUERY).withParameters(parameters).build();
             ResultSet resultSet = preparedStatement.executeQuery()) {
            // check whether the table have partitions or not using PARTITION_QUERY, create a single split for view/non-partition table
            if (!resultSet.next()) {
                LOGGER.debug("Getting as single Partition: ");
                blockWriter.writeRows((Block block, int rowNum) ->
                {
                    block.setValue(PARTITION_NUMBER, rowNum, "0");
                    //we wrote 1 row so we return 1
                    return 1;
                });
            }
            else {
                LOGGER.debug("Getting data with diff Partitions: ");
                // get partition details from DB2 meta data tables
                String columnName = getColumnName(parameters, getRequestOverrideConfig(getTableLayoutRequest));

                do {
                    // 1. Returns all partitions of table, we are not supporting constraints push down to filter partitions.
                    // 2. This API is not paginated, we could use order by and limit clause with offsets here.
                    blockWriter.writeRows((Block block, int rowNum) ->
                    {
                        block.setValue(PARTITION_NUMBER, rowNum, columnName + PARTITION_INFO_SEPARATOR + resultSet.getString("TABLE_PARTITION"));
                        //we wrote 1 row so we return 1
                        return 1;
                    });
                } while (resultSet.next());
            }
        }
    }

    /**
     * Split(s) will be created based on table partition. We are taking ContinuationToken from
     * GetSplitsRequest object and loop upto row count of the partitions, and inside loop we are
     * creating Split objects. In each Split object we are adding properties to be used in partition framing.
     *
     * @param blockAllocator
     * @param getSplitsRequest
     * @return
     */
    @Override
    public GetSplitsResponse doGetSplits(BlockAllocator blockAllocator, GetSplitsRequest getSplitsRequest)
    {
        LOGGER.info("{}: Catalog {}, table {}", getSplitsRequest.getQueryId(), getSplitsRequest.getTableName().getSchemaName(), getSplitsRequest.getTableName().getTableName());
        if (getSplitsRequest.getConstraints().isQueryPassThrough()) {
            LOGGER.info("QPT Split Requested");
            return setupQueryPassthroughSplit(getSplitsRequest);
        }

        int partitionContd = decodeContinuationToken(getSplitsRequest);
        Block partitions = getSplitsRequest.getPartitions();
        SpillLocation spillLocation = makeSpillLocation(getSplitsRequest);
        Split.Builder splitBuilder;
        Set<Split> splits = new HashSet<>();

        Map<String, String> identityConfigOptions = getSplitsRequest.getIdentity().getConfigOptions();
        String catalogCasingFilter = identityConfigOptions != null ? identityConfigOptions.get(EnvironmentConstants.CATALOG_CASING_FILTER) : null;

        LOGGER.debug("partitionContd: {}", partitionContd);

        for (int curPartition = partitionContd; curPartition < partitions.getRowCount(); curPartition++) {
            FieldReader locationReader = partitions.getFieldReader(PARTITION_NUMBER);
            locationReader.setPosition(curPartition);
            String partInfo = String.valueOf(locationReader.readText());

            LOGGER.debug("{}: Input partition is {}", getSplitsRequest.getQueryId(), partInfo);

            // We are passing partition column and partition number for each split(),
            // so that it can be used while framing the query where clause in
            // QueryStringBuilder as partition identification.
            // Included partition information to split if the table is partitioned
            // The partition value is "<column name>:::<partition>". A column name can itself contain ":::",
            // so split on the LAST separator to keep the whole column name.
            int separatorIndex = partInfo.lastIndexOf(PARTITION_INFO_SEPARATOR);
            if (separatorIndex >= 0) {
                splitBuilder = Split.newBuilder(spillLocation, makeEncryptionKey(getRequestOverrideConfig(getSplitsRequest)))
                        .add(PARTITIONING_COLUMN, partInfo.substring(0, separatorIndex))
                        .add(PARTITION_NUMBER, partInfo.substring(separatorIndex + PARTITION_INFO_SEPARATOR.length()));
            }
            else {
                splitBuilder = Split.newBuilder(spillLocation, makeEncryptionKey(getRequestOverrideConfig(getSplitsRequest)))
                        .add(PARTITION_NUMBER, partInfo);
            }

            if (catalogCasingFilter != null) {
                splitBuilder.add(EnvironmentConstants.CATALOG_CASING_FILTER, catalogCasingFilter);
            }

            splits.add(splitBuilder.build());
            if (splits.size() >= MAX_SPLITS_PER_REQUEST) {
                //We exceeded the number of split we want to return in a single request, return and provide a continuation token.
                return new GetSplitsResponse(getSplitsRequest.getCatalogName(), splits, encodeContinuationToken(curPartition));
            }
        }
        return new GetSplitsResponse(getSplitsRequest.getCatalogName(), splits, null);
    }

    /**
     * If the table have partitions fetch those partition details from DB2 metadata tables.
     * This information will be used while forming the custom query to get specific partition as a split.
     *
     * @param parameters
     * @throws Exception
     */
    private String getColumnName(List<String> parameters, AwsRequestOverrideConfiguration requestOverrideConfiguration) throws Exception
    {
        try (Connection connection = getJdbcConnectionFactory().getConnection(getCredentialProvider(requestOverrideConfiguration));
             PreparedStatement preparedStatement = new PreparedStatementBuilder().withConnection(connection).withQuery(Db2As400Constants.COLUMN_INFO_QUERY).withParameters(parameters).build();
             ResultSet resultSet = preparedStatement.executeQuery()) {
            if (resultSet.next()) {
                return resultSet.getString("COLUMN_NAME");
            }
            else {
                LOGGER.error("Column Name not found in the table {} ", parameters.get(1));
                throw new RuntimeException("Failed to retrieve column Name");
            }
        }
    }

    /**
     * Gets continuationToken from GetSplitsRequest.
     * if not found or not numeric it returns 0.
     *
     * @param request
     * @return
     */
    private int decodeContinuationToken(GetSplitsRequest request)
    {
        if (request.hasContinuationToken()) {
            return Integer.parseInt(request.getContinuationToken());
        }
        //No continuation token present
        return 0;
    }

    /**
     * Converts int value to string value.
     *
     * @param partition
     * @return
     */
    private String encodeContinuationToken(int partition)
    {
        return String.valueOf(partition);
    }

    /**
     * Logic to fetch schema name(s) from Db2 database.
     * Through jdbc call and executing sql query pulling all the schema names from Db2.
     *
     * @param connection
     * @param query
     * @return List<String>
     * @throws Exception
     */
    private List<String> getSchemaList(final Connection connection, String query) throws Exception
    {
        List<String> list = new ArrayList<>();
        try (Statement st = connection.createStatement();
             ResultSet rs = st.executeQuery(query)) {
            while (rs.next()) {
                list.add(rs.getString("NAME"));
            }
        }
        return list;
    }

    /**
     * Logic to fetch table name(s) for given schema. Through jdbc call and executing sql query pulling
     * all the table names from Db2 for a given schema.
     *
     * @param connection
     * @param query
     * @param schemaName
     * @return List<String>
     * @throws Exception
     */
    private List<String> getTableList(final Connection connection, String query, String schemaName) throws Exception
    {
        List<String> list = new ArrayList<>();
        try (PreparedStatement ps = connection.prepareStatement(query)) {
            ps.setString(1, schemaName);
            try (ResultSet rs = ps.executeQuery();) {
                while (rs.next()) {
                    list.add(rs.getString("NAME"));
                }
            }
        }
        return list;
    }

    /**
     * Appropriate data type to arrow type conversions will be done by fetching data types of columns.
     * This function creates the arrow Schema pojo from jdbc database metadata of the table.
     *
     * @param jdbcConnection
     * @param tableName
     * @param partitionSchema
     * @return
     * @throws Exception
     */
    @Override
    protected Schema getSchema(Connection jdbcConnection, TableName tableName, Schema partitionSchema, AwsRequestOverrideConfiguration requestOverrideConfiguration)
            throws Exception
    {
        SchemaBuilder schemaBuilder = SchemaBuilder.newBuilder();
        try (ResultSet resultSet = getColumns(jdbcConnection.getCatalog(), tableName, jdbcConnection.getMetaData());
             Connection connection = getJdbcConnectionFactory().getConnection(getCredentialProvider(requestOverrideConfiguration));
             PreparedStatement stmt = connection.prepareStatement(Db2As400Constants.COLUMN_INFO_QUERY)) {
            stmt.setString(1, tableName.getSchemaName());
            stmt.setString(2, tableName.getTableName());
            try (ResultSet dataTypeResultSet = stmt.executeQuery()) {
                HashMap<String, String> columnNameMap = new HashMap<>();
                // fetch data types of columns and prepare map with column name and typeName.
                while (dataTypeResultSet.next()) {
                    columnNameMap.put(dataTypeResultSet.getString("COLUMN_NAME"), dataTypeResultSet.getString("DATA_TYPE"));
                }

                while (resultSet.next()) {
                    Optional<ArrowType> columnType = JdbcArrowTypeConverter.toArrowType(
                            resultSet.getInt("DATA_TYPE"),
                            resultSet.getInt("COLUMN_SIZE"),
                            resultSet.getInt("DECIMAL_DIGITS"),
                            configOptions
                    );
                    String columnName = resultSet.getString("COLUMN_NAME");
                    String typeName = columnNameMap.get(columnName);
                    /*
                     * Converting REAL, DOUBLE, DECFLOAT data types into FLOAT8 since framework is unable to map it by default
                     */
                    if ("real".equalsIgnoreCase(typeName) || "double".equalsIgnoreCase(typeName) || "decfloat".equalsIgnoreCase(typeName)) {
                        columnType = Optional.of(Types.MinorType.FLOAT8.getType());
                    }

                    /*
                    If arrow type is struct then convert to VARCHAR, because struct is
                    considered as Unhandled type by JdbcRecordHandler's makeExtractor method.
                     */
                    else if (columnType.isPresent() && columnType.get().getTypeID().name().equalsIgnoreCase("Struct")) {
                        columnType = Optional.of(Types.MinorType.VARCHAR.getType());
                    }

                    /*
                     * converting into VARCHAR for non supported data types.
                     */
                    else if (columnType.isEmpty() || !SupportedTypes.isSupported(columnType.get())) {
                        columnType = Optional.of(Types.MinorType.VARCHAR.getType());
                    }

                    LOGGER.debug("columnType: " + columnType);
                    schemaBuilder.addField(FieldBuilder.newBuilder(columnName, columnType.get()).build());
                }

                partitionSchema.getFields().forEach(schemaBuilder::addField);
                return schemaBuilder.build();
            }
        }
    }
}
