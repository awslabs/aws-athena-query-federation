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
/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 * @note Portions of this file are attributable to:
 * https://github.com/prestodb/presto/blob/master/presto-mongodb/src/main/java/com/facebook/presto/mongodb/MongoSession.java
 */
package com.amazonaws.athena.connectors.docdb;

import com.amazonaws.athena.connector.lambda.data.Block;
import com.amazonaws.athena.connector.lambda.domain.predicate.EquatableValueSet;
import com.amazonaws.athena.connector.lambda.domain.predicate.Range;
import com.amazonaws.athena.connector.lambda.domain.predicate.ValueSet;
import com.amazonaws.athena.connector.substrait.SubstraitFunctionParser;
import com.amazonaws.athena.connector.substrait.SubstraitMetadataParser;
import com.amazonaws.athena.connector.substrait.model.ColumnPredicate;
import com.amazonaws.athena.connector.substrait.model.LogicalExpression;
import com.amazonaws.athena.connector.substrait.model.SubstraitOperator;
import com.amazonaws.athena.connector.substrait.model.SubstraitRelModel;
import io.substrait.proto.Plan;
import io.substrait.proto.SimpleExtensionDeclaration;
import org.apache.arrow.vector.complex.reader.FieldReader;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.arrow.vector.util.Text;
import org.bson.Document;
import org.bson.json.JsonParseException;
import org.bson.types.ObjectId;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Verify.verify;
import static java.util.stream.Collectors.toList;

/**
 * Collection of helper methods which build Documents for use in DocumentDB queries, including:
 * 1. Projections
 * 2. Predicates
 * 3. Queries (a collection of predicates)
 */
public final class QueryUtils
{
    private static final Logger logger = LoggerFactory.getLogger(QueryUtils.class);

    private static final String OR_OP = "$or";
    private static final String AND_OP = "$and";
    private static final String NOT_OP = "$not";
    private static final String NOR_OP = "$nor";

    private static final String EQ_OP = "$eq";
    private static final String NOT_EQ_OP = "$ne";
    private static final String EXISTS_OP = "$exists";
    private static final String GTE_OP = "$gte";
    private static final String GT_OP = "$gt";
    private static final String LT_OP = "$lt";
    private static final String LTE_OP = "$lte";
    private static final String IN_OP = "$in";
    private static final String NOTIN_OP = "$nin";
    private static final String COLUMN_NAME_ID = "_id";
    private static final Logger log = LoggerFactory.getLogger(QueryUtils.class);
    private static final long MICROSECONDS_PER_MILLISECOND = 1000L;

    private QueryUtils()
    {
    }

    /**
     * Given a Schema create a projection document which can be used to request only specific Document fields
     * from DocumentDB.
     *
     * @param schema The schema containing the requested projection.
     * @return A Document matching the requested field projections.
     */
    public static Document makeProjection(Schema schema)
    {
        Document output = new Document();
        for (Field field : schema.getFields()) {
            output.append(field.getName(), 1);
        }
        return output;
    }

    /**
     * Given a set of Constraints and the projection Schema, create the Query Document that can be used to
     * push predicates into DocumentDB.
     *
     * @param schema The schema containing the requested projection.
     * @param constraintSummary The set of constraints to apply to the query.
     * @return The Document to use as the query.
     */
    public static Document makeQuery(Schema schema, Map<String, ValueSet> constraintSummary)
    {
        return makeQuery(schema, constraintSummary, true);
    }

    static Document makeQuery(Schema schema, Map<String, ValueSet> constraintSummary, boolean translateObjectId)
    {
        Document query = new Document();
        for (Map.Entry<String, ValueSet> entry : constraintSummary.entrySet()) {
            Document doc = makePredicate(schema.findField(entry.getKey()), entry.getValue(), translateObjectId);
            if (doc != null) {
                query.putAll(doc);
            }
        }

        return query;
    }

    /**
     * Converts a single field constraint into a Document for use in a DocumentDB query.
     *
     * @param field The field for the given ValueSet constraint.
     * @param constraint The constraint to apply to the given field.
     * @return A Document describing the constraint for pushing down into DocumentDB.
     */
    public static Document makePredicate(Field field, ValueSet constraint)
    {
        return makePredicate(field, constraint, true);
    }

    private static Document makePredicate(Field field, ValueSet constraint, boolean translateObjectId)
    {
        String name = field.getName();

        if (constraint.isNone()) {
            return documentOf(name, isNullPredicate());
        }

        if (constraint.isAll()) {
            return documentOf(name, isNotNullPredicate());
        }

        if (constraint.isNullAllowed()) {
            //TODO: support nulls mixed with discrete value constraints
            return null;
        }

        if (constraint instanceof EquatableValueSet) {
            Block block = ((EquatableValueSet) constraint).getValues();
            List<Object> singleValues = new ArrayList<>();

            FieldReader fieldReader = block.getFieldReaders().get(0);
            for (int i = 0; i < block.getRowCount(); i++) {
                Document nextEqVal = new Document();
                fieldReader.setPosition(i);
                Object value = fieldReader.readObject();
                nextEqVal.put(EQ_OP, convert(value));
                singleValues.add(nextEqVal);
            }

            return orPredicate(singleValues.stream()
                    .map(next -> new Document(name, next))
                    .collect(toList()));
        }

        List<Object> singleValues = new ArrayList<>();
        List<Document> disjuncts = new ArrayList<>();
        for (Range range : constraint.getRanges().getOrderedRanges()) {
            if (range.isSingleValue()) {
                singleValues.add(convert(range.getSingleValue()));
            }
            else {
                Document rangeConjuncts = new Document();
                if (!range.getLow().isLowerUnbounded()) {
                    switch (range.getLow().getBound()) {
                        case ABOVE:
                            rangeConjuncts.put(GT_OP, convert(range.getLow().getValue()));
                            break;
                        case EXACTLY:
                            rangeConjuncts.put(GTE_OP, convert(range.getLow().getValue()));
                            break;
                        case BELOW:
                            throw new IllegalArgumentException("Low Marker should never use BELOW bound: " + range);
                        default:
                            throw new AssertionError("Unhandled bound: " + range.getLow().getBound());
                    }
                }
                if (!range.getHigh().isUpperUnbounded()) {
                    switch (range.getHigh().getBound()) {
                        case ABOVE:
                            throw new IllegalArgumentException("High Marker should never use ABOVE bound: " + range);
                        case EXACTLY:
                            rangeConjuncts.put(LTE_OP, convert(range.getHigh().getValue()));
                            break;
                        case BELOW:
                            rangeConjuncts.put(LT_OP, convert(range.getHigh().getValue()));
                            break;
                        default:
                            throw new AssertionError("Unhandled bound: " + range.getHigh().getBound());
                    }
                }
                // If rangeConjuncts is null, then the range was ALL, which should already have been checked for
                verify(!rangeConjuncts.isEmpty());
                disjuncts.add(rangeConjuncts);
            }
        }

        // Add back all of the possible single values either as an equality or an IN predicate
        if (!singleValues.isEmpty()) {
            disjuncts.add(buildEqualityPredicate(singleValues, translateObjectId && COLUMN_NAME_ID.equals(name)));
        }

        return orPredicate(disjuncts.stream()
                .map(disjunct -> new Document(name, disjunct))
                .collect(toList()));
    }

    /**
     * Parses DocDB/MongoDB Json Filter/Projection to confirm its valid and convert it to Doc
     * @param filter json's based filter
     * @return Document
     */
    public static Document parseFilter(String filter)
    {
        try {
            return Document.parse(filter);
        }
        catch (JsonParseException e) {
            throw new IllegalArgumentException("Can't parse 'filter' argument as json", e);
        }
    }

    /**
     * Parses Substrait plan and extracts filter predicates per column
     */
    public static Map<String, List<ColumnPredicate>> buildFilterPredicatesFromPlan(Plan plan)
    {
        if (plan == null || plan.getRelationsList().isEmpty()) {
            return new HashMap<>();
        }

        SubstraitRelModel substraitRelModel = SubstraitRelModel.buildSubstraitRelModel(
                plan.getRelations(0).getRoot().getInput());
        if (substraitRelModel.getFilterRel() == null) {
            return new HashMap<>();
        }

        List<SimpleExtensionDeclaration> extensionDeclarations = plan.getExtensionsList();
        List<String> tableColumns = SubstraitMetadataParser.getTableColumns(substraitRelModel);

        return SubstraitFunctionParser.getColumnPredicatesMap(
                extensionDeclarations,
                substraitRelModel.getFilterRel().getCondition(),
                tableColumns);
    }

    /**
     * Enhanced query builder that tries tree-based approach, else returns all documents if query generation fails
     * Example: "job_title IN ('A', 'B') OR job_title < 'C'" → {"$or": [{"job_title": {"$in": ["A", "B"]}}, {"job_title": {"$lt": "C"}}]}
     */
    public static Document makeEnhancedQueryFromPlan(Plan plan)
    {
        return makeEnhancedQueryFromPlan(plan, true);
    }

    static Document makeEnhancedQueryFromPlan(Plan plan, boolean translateObjectId)
    {
        if (plan == null || plan.getRelationsList().isEmpty()) {
            return new Document();
        }

        // Extract Substrait relation model from the plan to access filter conditions
        SubstraitRelModel substraitRelModel = SubstraitRelModel.buildSubstraitRelModel(
                plan.getRelations(0).getRoot().getInput());
        if (substraitRelModel.getFilterRel() == null) {
            return new Document();
        }

        final List<SimpleExtensionDeclaration> extensionDeclarations = plan.getExtensionsList();
        final List<String> tableColumns = SubstraitMetadataParser.getTableColumns(substraitRelModel);

        // This handles cases like "A OR B OR C" correctly as OR operations
        try {
            final LogicalExpression logicalExpr = SubstraitFunctionParser.parseLogicalExpression(
                    extensionDeclarations,
                    substraitRelModel.getFilterRel().getCondition(),
                    tableColumns);

            if (logicalExpr == null) {
                throw new RuntimeException("Failed to parse the filter into a logical expression. "
                        + "Refusing to return all documents unfiltered.");
            }
            return makeQueryFromLogicalExpression(logicalExpr, translateObjectId);
        }
        catch (Exception e) {
            logger.error("Failed to parse Substrait plan into query filter.", e);
            throw new RuntimeException("Failed to parse Substrait plan into query filter. "
                    + "Refusing to return all documents unfiltered.", e);
        }
    }
    /**
     * Converts a LogicalExpression tree to MongoDB filter Document while preserving logical structure
     * Example: OR(EQUAL(job_title, 'A'), EQUAL(job_title, 'B')) → {"$or": [{"job_title": {"$eq": "A"}}, {"job_title": {"$eq": "B"}}]}
     */
    static Document makeQueryFromLogicalExpression(LogicalExpression expression)
    {
        return makeQueryFromLogicalExpression(expression, true);
    }

    static Document makeQueryFromLogicalExpression(LogicalExpression expression, boolean translateObjectId)
    {
        if (expression == null) {
            return new Document();
        }

        // Handle leaf nodes (individual predicates like job_title = 'Engineer')
        if (expression.isLeaf()) {
            // Convert leaf predicate to MongoDB document using existing convertColumnPredicatesToDoc logic
            // This ensures all existing optimizations (like $in for multiple EQUAL values) are preserved
            ColumnPredicate predicate = expression.getLeafPredicate();
            return convertColumnPredicatesToDoc(predicate.getColumn(),
                    Collections.singletonList(predicate), translateObjectId);
        }

        // Handle logical operators (AND/OR nodes with children)
        // Recursively convert each child expression to MongoDB document
        List<Document> childDocuments = new ArrayList<>();
        for (LogicalExpression child : expression.getChildren()) {
            Document childDoc = makeQueryFromLogicalExpression(child, translateObjectId);
            if (childDoc != null && !childDoc.isEmpty()) {
                childDocuments.add(childDoc);
            }
        }

        if (childDocuments.isEmpty()) {
            return new Document();
        }
        if (childDocuments.size() == 1) {
            // Single child - no need for logical operator wrapper
            return childDocuments.get(0);
        }

        // Apply the logical operator to combine child documents
        // Example: AND → {"$and": [child1, child2]}, OR → {"$or": [child1, child2]}
        switch (expression.getOperator()) {
            case AND:
                return new Document(AND_OP, childDocuments); // {"$and": [{"col1": "val1"}, {"col2": "val2"}]}
            case OR:
                return new Document(OR_OP, childDocuments);   // {"$or": [{"col1": "val1"}, {"col2": "val2"}]}
            default:
                throw new UnsupportedOperationException(
                        "Unsupported logical operator: " + expression.getOperator());
        }
    }

    /**
     * Converts a list of ColumnPredicates into a MongoDB predicate Document
     */
    private static Document convertColumnPredicatesToDoc(String column, List<ColumnPredicate> colPreds, boolean translateObjectId)
    {
        if (colPreds == null || colPreds.isEmpty()) {
            return new Document();
        }

        boolean useObjectId = translateObjectId && COLUMN_NAME_ID.equals(column);
        List<Object> equalValues = new ArrayList<>();
        List<Document> otherPredicates = new ArrayList<>();
        for (ColumnPredicate pred : colPreds) {
            Object value = convertSubstraitValue(pred);
            SubstraitOperator op = pred.getOperator();
            switch (op) {
                case IS_NULL:
                    otherPredicates.add(isNullPredicate());
                    break;
                case IS_NOT_NULL:
                    otherPredicates.add(isNotNullPredicate());
                    break;
                case EQUAL:
                    equalValues.add(value);
                    break;
                case NOT_EQUAL:
                    otherPredicates.add(new Document(NOT_EQ_OP, value));
                    break;
                case GREATER_THAN:
                    otherPredicates.add(new Document(GT_OP, value));
                    break;
                case GREATER_THAN_OR_EQUAL_TO:
                    otherPredicates.add(new Document(GTE_OP, value));
                    break;
                case LESS_THAN:
                    otherPredicates.add(new Document(LT_OP, value));
                    break;
                case LESS_THAN_OR_EQUAL_TO:
                    otherPredicates.add(new Document(LTE_OP, value));
                    break;
                case NOT_IN:
                    if (value instanceof List && !((List<?>) value).isEmpty()) {
                        otherPredicates.add(buildValueListPredicate(NOTIN_OP, (List<?>) value, useObjectId));
                    }
                    break;
                case NAND:
                    return handleNandOperator((List<ColumnPredicate>) value, translateObjectId);
                case NOR:
                    return handleNorOperator((List<ColumnPredicate>) value, translateObjectId);
                default:
                    throw new UnsupportedOperationException("Unsupported operator: " + op);
            }
        }
        return buildFinalDocument(column, equalValues, otherPredicates, useObjectId);
    }

    /**
     * Handles NAND operator: NOT(A AND B AND C) with null exclusion for filtered columns.
     */
    private static Document handleNandOperator(List<ColumnPredicate> children, boolean translateObjectId)
    {
        List<Document> andConditions = buildChildDocuments(children, translateObjectId);
        Set<String> columns = collectColumns(children);

        Document nandCondition = new Document(NOR_OP, Collections.singletonList(new Document(AND_OP, andConditions)));
        List<Document> finalConditions = buildNullExclusionConditions(columns);
        finalConditions.add(nandCondition);
        return new Document(AND_OP, finalConditions);
    }

    /**
     * Handles NOR operator with null exclusion for filtered columns to maintain backward
     * compatibility with filtration through Constraints.
     */
    private static Document handleNorOperator(List<ColumnPredicate> children, boolean translateObjectId)
    {
        List<Document> orConditions = buildChildDocuments(children, translateObjectId);
        Set<String> columns = collectColumns(children);

        Document norCondition = new Document(NOR_OP, orConditions);
        List<Document> finalConditions = buildNullExclusionConditions(columns);
        finalConditions.add(norCondition);
        return new Document(AND_OP, finalConditions);
    }

    /**
     * Collects non-null column names from a list of predicates.
     */
    private static Set<String> collectColumns(List<ColumnPredicate> predicates)
    {
        Set<String> columns = new HashSet<>();
        for (ColumnPredicate child : predicates) {
            if (child.getColumn() != null) {
                columns.add(child.getColumn());
            }
        }
        return columns;
    }

    /**
     * Builds null exclusion conditions ({$ne: null}) for the given columns.
     */
    private static List<Document> buildNullExclusionConditions(Set<String> columns)
    {
        List<Document> conditions = new ArrayList<>();
        for (String col : columns) {
            conditions.add(new Document(col, isNotNullPredicate()));
        }
        return conditions;
    }

    /**
     * Builds the final MongoDB document from accumulated equality values and other predicates.
     */
    private static Document buildFinalDocument(String column, List<Object> equalValues, List<Document> otherPredicates, boolean useObjectId)
    {
        if (!equalValues.isEmpty()) {
            Document equalPredicate = buildEqualityPredicate(equalValues, useObjectId);
            if (!otherPredicates.isEmpty()) {
                return buildAndConditionsForColumn(column, equalPredicate, otherPredicates);
            }
            return documentOf(column, equalPredicate);
        }
        else if (!otherPredicates.isEmpty()) {
            return buildNotEqualAwareResult(column, otherPredicates);
        }
        return new Document();
    }

    private static Document buildEqualityPredicate(List<Object> values, boolean useObjectId)
    {
        if (values.size() == 1) {
            Object value = values.get(0);
            return documentOf(EQ_OP, useObjectId ? new ObjectId(value.toString()) : value);
        }
        return buildValueListPredicate(IN_OP, values, useObjectId);
    }

    private static Document buildValueListPredicate(String operator, List<?> values, boolean useObjectId)
    {
        if (useObjectId) {
            return documentOf(operator, values.stream().map(value -> new ObjectId(value.toString())).collect(toList()));
        }
        return documentOf(operator, values);
    }

    /**
     * Handles non-EQUAL predicates with special null exclusion for NOT_EQUAL operations
     * to match SQL semantics where column <> 'value' should not match null rows.
     */
    private static Document buildNotEqualAwareResult(String column, List<Document> otherPredicates)
    {
        boolean hasNotEqual = otherPredicates.stream()
                .anyMatch(doc -> doc.containsKey(NOT_EQ_OP) && doc.get(NOT_EQ_OP) != null);

        if (hasNotEqual && otherPredicates.size() == 1) {
            Document notEqualPred = otherPredicates.get(0);
            Document nullExclusion = new Document(column, isNotNullPredicate());
            return new Document(AND_OP, Arrays.asList(nullExclusion, new Document(column, notEqualPred)));
        }
        else if (otherPredicates.size() > 1) {
            return buildOrConditionsWithNotEqualHandling(column, otherPredicates);
        }
        else {
            return documentOf(column, otherPredicates.get(0));
        }
    }

    private static Document documentOf(String key, Object value)
    {
        return new Document(key, value);
    }

    private static Document orPredicate(List<Document> values)
    {
        checkState(!values.isEmpty());
        if (values.size() == 1) {
            return values.get(0);
        }
        return new Document(OR_OP, values);
    }

    private static Document isNullPredicate()
    {
        return documentOf(EXISTS_OP, true).append(EQ_OP, null);
    }

    private static Document isNotNullPredicate()
    {
        return documentOf(NOT_EQ_OP, null);
    }

    private static Object convert(Object value)
    {
        if (value instanceof Text) {
            return ((Text) value).toString();
        }
        return value;
    }

    /**
     * Converts NumberLong values to Date objects for datetime fields
     */
    private static Object convertSubstraitValue(ColumnPredicate pred)
    {
        Object value = pred.getValue();
        // Check if this is a datetime field and value is NumberLong
        if (value instanceof Long && pred.getArrowType() instanceof ArrowType.Timestamp) {
            Long epochValue = (Long) value;
            Long milliseconds = epochValue / MICROSECONDS_PER_MILLISECOND;
            // Convert to Date object for MongoDB ISODate format
            return new Date(milliseconds);
        }
        else if (value instanceof Text) {
            return ((Text) value).toString();
        }
        else if (value instanceof BigDecimal) {
            return ((BigDecimal) value).doubleValue();
        }
        return value;
    }

    /**
     * Helper method to build AND conditions for a column with multiple predicates
     */
    private static Document buildAndConditionsForColumn(String column, Document firstPredicate, List<Document> otherPredicates)
    {
        List<Document> andConditions = new ArrayList<>();
        andConditions.add(new Document(column, firstPredicate));
        for (Document otherPred : otherPredicates) {
            andConditions.add(new Document(column, otherPred));
        }
        return new Document(AND_OP, andConditions);
    }

    /**
     * Helper method to build OR conditions with special NOT_EQUAL handling
     */
    private static Document buildOrConditionsWithNotEqualHandling(String column, List<Document> predicates)
    {
        List<Document> orConditions = new ArrayList<>();
        for (Document predicate : predicates) {
            if (predicate.containsKey(NOT_EQ_OP) && predicate.get(NOT_EQ_OP) != null) {
                // Add null exclusion only for NOT_EQUAL predicates with non-null values
                Document nullExclusion = new Document(column, isNotNullPredicate());
                Document notEqualCondition = new Document(column, predicate);
                orConditions.add(new Document(AND_OP, Arrays.asList(nullExclusion, notEqualCondition)));
            }
            else {
                // Keep other predicates unchanged (GREATER_THAN, LESS_THAN, etc.)
                orConditions.add(new Document(column, predicate));
            }
        }
        return new Document(OR_OP, orConditions);
    }

    /**
     * Helper method to build conditions from child predicates
     */
    private static List<Document> buildChildDocuments(List<ColumnPredicate> children, boolean translateObjectId)
    {
        List<Document> childDocuments = new ArrayList<>();
        for (ColumnPredicate child : children) {
            Document childDoc = convertColumnPredicatesToDoc(
                    child.getColumn(),
                    Collections.singletonList(child), translateObjectId
            );
            childDocuments.add(childDoc);
        }
        return childDocuments;
    }
}
