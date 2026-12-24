/*-
 * #%L
 * athena-redshift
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
package com.amazonaws.athena.connectors.redshift;

import com.amazonaws.athena.connector.lambda.QueryStatusChecker;
import com.amazonaws.athena.connector.lambda.data.BlockSpiller;
import com.amazonaws.athena.connector.lambda.domain.Split;
import com.amazonaws.athena.connector.lambda.domain.TableName;
import com.amazonaws.athena.connector.lambda.domain.predicate.Constraints;
import com.amazonaws.athena.connector.lambda.exceptions.AthenaConnectorException;
import com.amazonaws.athena.connector.lambda.records.ReadRecordsRequest;
import com.amazonaws.athena.connectors.jdbc.connection.DatabaseConnectionConfig;
import com.amazonaws.athena.connectors.jdbc.connection.DatabaseConnectionInfo;
import com.amazonaws.athena.connectors.jdbc.connection.GenericJdbcConnectionFactory;
import com.amazonaws.athena.connectors.jdbc.connection.JdbcConnectionFactory;
import com.amazonaws.athena.connectors.jdbc.manager.JDBCUtil;
import com.amazonaws.athena.connectors.jdbc.manager.JdbcSplitQueryBuilder;
import com.amazonaws.athena.connectors.postgresql.PostGreSqlMetadataHandler;
import com.amazonaws.athena.connectors.postgresql.PostGreSqlMuxCompositeHandler;
import com.amazonaws.athena.connectors.postgresql.PostGreSqlRecordHandler;
import com.amazonaws.athena.connectors.postgresql.PostgreSqlFederationExpressionParser;
import org.apache.arrow.util.VisibleForTesting;
import org.apache.arrow.vector.types.pojo.Schema;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.services.athena.AthenaClient;
import software.amazon.awssdk.services.glue.model.ErrorDetails;
import software.amazon.awssdk.services.glue.model.FederationSourceErrorCode;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.secretsmanager.SecretsManagerClient;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Collections;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import static com.amazonaws.athena.connectors.postgresql.PostGreSqlConstants.POSTGRES_QUOTE_CHARACTER;
import static com.amazonaws.athena.connectors.redshift.RedshiftConstants.REDSHIFT_DEFAULT_PORT;
import static com.amazonaws.athena.connectors.redshift.RedshiftConstants.REDSHIFT_DRIVER_CLASS;
import static com.amazonaws.athena.connectors.redshift.RedshiftConstants.REDSHIFT_NAME;

public class RedshiftRecordHandler
        extends PostGreSqlRecordHandler
{
    private static final Logger LOGGER = LoggerFactory.getLogger(RedshiftRecordHandler.class);

    /**
     * Optional Lambda environment property that overrides the namespace prefix applied to each STS
     * principal tag when it is set as a Redshift session context variable. Defaults to "app", so a
     * principal tag "vendor_id" becomes the session variable "app.vendor_id", readable in an RLS
     * policy via current_setting('app.vendor_id', true).
     */
    private static final String PRINCIPAL_TAG_PREFIX_OPTION = "principal_tag_config_prefix";
    private static final String DEFAULT_PRINCIPAL_TAG_PREFIX = "app";

    /**
     * Lambda environment property containing a comma-separated allowlist of principal tag keys that
     * may be promoted to Redshift session context. This is fail-safe (deny by default): when
     * unset/empty, NO principal tags are applied. To apply tags you must either name them
     * explicitly (e.g. "vendor_id,tenant_id") or use the wildcard "*" to apply every tag.
     */
    private static final String PRINCIPAL_TAG_ALLOWLIST_OPTION = "principal_tag_allowlist";

    /**
     * Wildcard value for {@link #PRINCIPAL_TAG_ALLOWLIST_OPTION} that opts in to applying every STS
     * principal tag, overriding the fail-safe default of applying none.
     */
    private static final String PRINCIPAL_TAG_ALLOWLIST_WILDCARD = "*";

    // set_config(name, value, is_local). is_local = TRUE scopes the setting to the current
    // transaction only, so it is discarded when the per-split transaction commits and never leaks
    // to another caller through the pooled connection.
    @VisibleForTesting
    static final String SET_CONFIG_SQL = "SELECT set_config(?, ?, TRUE)";

    private final String principalTagPrefix;
    private final Set<String> allowedPrincipalTagKeys;
    private final boolean allowAllPrincipalTags;

    /**
     * Holds the STS principal tags for the currently executing readWithConstraint invocation so
     * that they are available inside buildSplitSql (which does not receive the request/identity).
     * A Lambda execution environment processes a single invocation at a time, so a per-instance
     * field is safe; it is populated at the start of readWithConstraint and cleared afterwards.
     */
    private volatile Map<String, String> currentPrincipalTags = Collections.emptyMap();

    /**
     * Test seam that mimics {@link #readWithConstraint} populating the per-invocation principal
     * tags, so {@link #buildSplitSql} / {@link #applyPrincipalTagSessionContext} can be exercised
     * without standing up the full record-reading pipeline.
     */
    @VisibleForTesting
    void setCurrentPrincipalTags(Map<String, String> principalTags)
    {
        this.currentPrincipalTags = (principalTags == null) ? Collections.emptyMap() : principalTags;
    }

    /**
     * Instantiates handler to be used by Lambda function directly.
     *
     * Recommend using {@link PostGreSqlMuxCompositeHandler} instead.
     */
    public RedshiftRecordHandler(java.util.Map<String, String> configOptions)
    {
        this(JDBCUtil.getSingleDatabaseConfigFromEnv(REDSHIFT_NAME, configOptions), configOptions);
    }

    public RedshiftRecordHandler(DatabaseConnectionConfig databaseConnectionConfig, java.util.Map<String, String> configOptions)
    {
        super(databaseConnectionConfig, S3Client.create(), SecretsManagerClient.create(), AthenaClient.create(),
                new GenericJdbcConnectionFactory(databaseConnectionConfig, PostGreSqlMetadataHandler.JDBC_PROPERTIES,
                        new DatabaseConnectionInfo(REDSHIFT_DRIVER_CLASS, REDSHIFT_DEFAULT_PORT)),
                        new RedshiftSqlQueryStringBuilder(POSTGRES_QUOTE_CHARACTER, new PostgreSqlFederationExpressionParser(POSTGRES_QUOTE_CHARACTER)), configOptions);
        this.principalTagPrefix = resolvePrincipalTagPrefix(configOptions);
        this.allowAllPrincipalTags = resolvePrincipalTagAllowAll(configOptions);
        this.allowedPrincipalTagKeys = resolvePrincipalTagAllowlist(configOptions);
    }

    @VisibleForTesting
    RedshiftRecordHandler(DatabaseConnectionConfig databaseConnectionConfig, S3Client amazonS3, SecretsManagerClient secretsManager, AthenaClient athena, JdbcConnectionFactory jdbcConnectionFactory, JdbcSplitQueryBuilder jdbcSplitQueryBuilder, java.util.Map<String, String> configOptions)
    {
        super(databaseConnectionConfig, amazonS3, secretsManager, athena, jdbcConnectionFactory, jdbcSplitQueryBuilder, configOptions);
        this.principalTagPrefix = resolvePrincipalTagPrefix(configOptions);
        this.allowAllPrincipalTags = resolvePrincipalTagAllowAll(configOptions);
        this.allowedPrincipalTagKeys = resolvePrincipalTagAllowlist(configOptions);
    }

    /**
     * Captures the caller's STS principal tags for this invocation, then delegates to the base
     * read path. The captured tags are consumed in {@link #buildSplitSql} and cleared afterwards.
     */
    @Override
    public void readWithConstraint(BlockSpiller blockSpiller, ReadRecordsRequest readRecordsRequest, QueryStatusChecker queryStatusChecker)
            throws Exception
    {
        Map<String, String> principalTags = (readRecordsRequest.getIdentity() == null)
                ? null
                : readRecordsRequest.getIdentity().getPrincipalTags();
        this.currentPrincipalTags = (principalTags == null) ? Collections.emptyMap() : principalTags;
        try {
            super.readWithConstraint(blockSpiller, readRecordsRequest, queryStatusChecker);
        }
        finally {
            this.currentPrincipalTags = Collections.emptyMap();
        }
    }

    /**
     * Applies the captured STS principal tags as transaction-local Redshift session context, then
     * builds the split SQL exactly as the parent handler does. Because the base readWithConstraint
     * has already opened the connection with autoCommit=false and calls this method on that same
     * connection immediately before executeQuery(), the set_config values are in effect for the
     * subsequent query and are discarded when the transaction commits.
     */
    @Override
    public PreparedStatement buildSplitSql(Connection jdbcConnection, String catalogName, TableName tableName, Schema schema, Constraints constraints, Split split)
    {
        applyPrincipalTagSessionContext(jdbcConnection);
        return super.buildSplitSql(jdbcConnection, catalogName, tableName, schema, constraints, split);
    }

    /**
     * For each STS principal tag (subject to the optional allowlist), issues
     * set_config('&lt;prefix&gt;.&lt;tagKey&gt;', '&lt;tagValue&gt;', TRUE) on the supplied
     * connection. The name and value are bound as parameters so tag content cannot inject SQL.
     */
    private void applyPrincipalTagSessionContext(Connection connection)
    {
        Map<String, String> tags = this.currentPrincipalTags;
        if (tags == null || tags.isEmpty()) {
            return;
        }
        // Fail-safe (deny by default): with no wildcard and an empty allowlist, no tags propagate.
        if (!allowAllPrincipalTags && allowedPrincipalTagKeys.isEmpty()) {
            LOGGER.debug("Skipping all {} principal tag(s): allowlist is empty (fail-safe deny by default)", tags.size());
            return;
        }

        // Drive off the allowlist when it is explicit: iterate the (typically small, static) set of
        // permitted keys and pull each value from the caller's tags. Only the wildcard falls back to
        // iterating whatever tags the caller actually presented, since there is no fixed key list.
        Set<String> keysToApply = allowAllPrincipalTags ? tags.keySet() : allowedPrincipalTagKeys;

        try (PreparedStatement statement = connection.prepareStatement(SET_CONFIG_SQL)) {
            int applied = 0;
            for (String tagKey : keysToApply) {
                if (tagKey == null || tagKey.trim().isEmpty()) {
                    continue;
                }
                // With an explicit allowlist the caller may not have supplied every permitted key;
                // skip any that are absent rather than setting them to an empty value.
                if (!tags.containsKey(tagKey)) {
                    LOGGER.debug("Allowlisted principal tag '{}' not present on the caller; skipping", tagKey);
                    continue;
                }
                String tagValue = tags.get(tagKey);
                String sessionVariable = principalTagPrefix + "." + tagKey.trim();
                statement.setString(1, sessionVariable);
                statement.setString(2, tagValue == null ? "" : tagValue);
                // set_config is a SELECT that returns a row. Use executeQuery and fully close the
                // ResultSet so no unconsumed result is left dangling on this connection. Leaving a
                // pending SELECT result in an autoCommit=false transaction interferes with the
                // streaming cursor the base handler opens next and aborts the transaction.
                try (ResultSet resultSet = statement.executeQuery()) {
                    // Drain the single-row result; the returned value is the applied setting.
                    resultSet.next();
                }
                applied++;
                // Deliberately do not log tag values; they may be sensitive attributes.
                LOGGER.debug("Applied transaction-local session context '{}' from STS principal tag", sessionVariable);
            }
            LOGGER.info("Applied {} STS principal tag(s) as Redshift session context for this transaction", applied);
        }
        catch (SQLException e) {
            // Roll back so a failed set_config does not leave the transaction in an aborted state.
            // Without this, the pooled connection would be returned to Hikari still poisoned and the
            // next invocation would fail before running any of its own statements.
            try {
                connection.rollback();
            }
            catch (SQLException rollbackException) {
                LOGGER.warn("Rollback after set_config failure also failed", rollbackException);
            }
            throw new AthenaConnectorException("Failed to apply STS principal tags as Redshift session context: " + e.getMessage(),
                    ErrorDetails.builder().errorCode(FederationSourceErrorCode.INTERNAL_SERVICE_EXCEPTION.toString()).build());
        }
    }

    private static String resolvePrincipalTagPrefix(Map<String, String> configOptions)
    {
        String configured = (configOptions == null) ? null : configOptions.get(PRINCIPAL_TAG_PREFIX_OPTION);
        return (configured == null || configured.trim().isEmpty()) ? DEFAULT_PRINCIPAL_TAG_PREFIX : configured.trim();
    }

    /**
     * Returns true when the allowlist contains the "*" wildcard token, opting in to applying every
     * STS principal tag. Absent the wildcard, only explicitly named keys are applied.
     */
    private static boolean resolvePrincipalTagAllowAll(Map<String, String> configOptions)
    {
        String configured = (configOptions == null) ? null : configOptions.get(PRINCIPAL_TAG_ALLOWLIST_OPTION);
        if (configured == null || configured.trim().isEmpty()) {
            return false;
        }
        for (String key : configured.split(",")) {
            if (PRINCIPAL_TAG_ALLOWLIST_WILDCARD.equals(key.trim())) {
                return true;
            }
        }
        return false;
    }

    /**
     * Resolves the set of explicitly named principal tag keys from the allowlist. The "*" wildcard
     * token is not treated as a literal key (it is handled by {@link #resolvePrincipalTagAllowAll}).
     * An empty result means fail-safe deny: no tags are applied unless the wildcard is set.
     */
    private static Set<String> resolvePrincipalTagAllowlist(Map<String, String> configOptions)
    {
        String configured = (configOptions == null) ? null : configOptions.get(PRINCIPAL_TAG_ALLOWLIST_OPTION);
        if (configured == null || configured.trim().isEmpty()) {
            return Collections.emptySet();
        }
        Set<String> keys = new HashSet<>();
        for (String key : configured.split(",")) {
            String trimmed = key.trim();
            if (!trimmed.isEmpty() && !PRINCIPAL_TAG_ALLOWLIST_WILDCARD.equals(trimmed)) {
                keys.add(trimmed);
            }
        }
        return keys;
    }

    @Override
    protected boolean enableCaseSensitivelyLookUpSession(Connection connection)
    {
        try {
            return connection.createStatement().execute("SET enable_case_sensitive_identifier to TRUE;");
        }
        catch (SQLException e) {
            LOGGER.error("Failed to set enable_case_sensitive_identifier to TRUE for Redshift, ignore setting....", e);
        }
        return false;
    }

    @Override
    protected boolean disableCaseSensitivelyLookUpSession(Connection connection)
    {
        try {
            return connection.createStatement().execute("SET enable_case_sensitive_identifier to FALSE;");
        }
        catch (SQLException e) {
            LOGGER.error("Failed to set enable_case_sensitive_identifier to FALSE for Redshift, ignore setting....", e);
        }
        return false;
    }
}
