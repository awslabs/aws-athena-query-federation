# Amazon Athena DocumentDB Connector

This connector enables Amazon Athena to communicate with your DocumentDB instance(s), making your DocumentDB data accessible via SQL. The also works with any MongoDB compatible endpoint.

Documentation has moved [here](https://docs.aws.amazon.com/athena/latest/ug/connectors-docdb.html).

## Filtering by string IDs

By default, the connector converts `_id` values in equality and list filters to BSON `ObjectId` values.
If your collections store `_id` as a string, set the connector Lambda function's environment variable
`translate_object_id` to `false`. This preserves strings, including UUIDs and 24-character hexadecimal IDs,
for all collections queried through that function.
