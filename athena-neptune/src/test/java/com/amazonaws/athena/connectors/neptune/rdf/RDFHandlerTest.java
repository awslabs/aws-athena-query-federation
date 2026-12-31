/*-
 * #%L
 * athena-neptune
 * %%
 * Copyright (C) 2019 - 2026 Amazon Web Services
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
package com.amazonaws.athena.connectors.neptune.rdf;

import com.amazonaws.athena.connector.lambda.QueryStatusChecker;
import com.amazonaws.athena.connector.lambda.data.BlockSpiller;
import com.amazonaws.athena.connector.lambda.data.SchemaBuilder;
import com.amazonaws.athena.connector.lambda.domain.Split;
import com.amazonaws.athena.connector.lambda.domain.TableName;
import com.amazonaws.athena.connector.lambda.domain.predicate.Constraints;
import com.amazonaws.athena.connector.lambda.domain.spill.S3SpillLocation;
import com.amazonaws.athena.connector.lambda.exceptions.AthenaConnectorException;
import com.amazonaws.athena.connector.lambda.records.ReadRecordsRequest;
import com.amazonaws.athena.connector.lambda.security.FederatedIdentity;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;

import java.util.Collections;

import static com.amazonaws.athena.connector.lambda.domain.predicate.Constraints.DEFAULT_NO_LIMIT;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@RunWith(MockitoJUnitRunner.class)
public class RDFHandlerTest
{
    private static final FederatedIdentity IDENTITY = new FederatedIdentity("arn", "account", Collections.emptyMap(), Collections.emptyList(), Collections.emptyMap());

    @Mock
    private NeptuneSparqlConnection neptuneConnection;

    private RDFHandler handler;

    @Before
    public void setUp() throws Exception
    {
        handler = new RDFHandler(neptuneConnection);
    }

    private static ReadRecordsRequest classModeRequest(String... columns)
    {
        SchemaBuilder builder = SchemaBuilder.newBuilder()
                .addMetadata("querymode", "class")
                .addMetadata("classuri", "ex:Person")
                .addMetadata("subject", "person")
                .addMetadata("preds_prefix", "ex")
                .addMetadata("prefix_ex", "http://example.org/");
        for (String column : columns) {
            builder.addStringField(column);
        }
        Schema schema = builder.build();
        S3SpillLocation spillLocation = S3SpillLocation.newBuilder().withBucket("bucket").withSplitId("split")
                .withQueryId("query").withIsDirectory(true).build();
        return new ReadRecordsRequest(IDENTITY, "catalog", "query", new TableName("db", "people"), schema,
                Split.newBuilder(spillLocation, null).build(),
                new Constraints(Collections.emptyMap(), Collections.emptyList(), Collections.emptyList(), DEFAULT_NO_LIMIT, Collections.emptyMap(), null),
                1_000_000L, 0L);
    }

    @Test
    public void classMode_invalidColumnName_throwsBeforeQuery() throws Exception
    {
        ReadRecordsRequest request = classModeRequest("first name");

        assertThrows(AthenaConnectorException.class, () ->
                handler.executeQuery(request, mock(QueryStatusChecker.class), mock(BlockSpiller.class), Collections.emptyMap()));
        verify(neptuneConnection, never()).runQuery(anyString());
    }

    @Test
    public void classMode_validColumnNames_buildsQuery() throws Exception
    {
        when(neptuneConnection.hasNext()).thenReturn(false);

        handler.executeQuery(classModeRequest("person", "name", "age_2", "prénom"),
                mock(QueryStatusChecker.class), mock(BlockSpiller.class), Collections.emptyMap());

        ArgumentCaptor<String> sparql = ArgumentCaptor.forClass(String.class);
        verify(neptuneConnection).runQuery(sparql.capture());
        assertTrue(sparql.getValue().contains("select ?person ?name ?age_2 ?prénom"));
        assertTrue(sparql.getValue().contains("?person ex:prénom ?prénom ."));
    }
}
