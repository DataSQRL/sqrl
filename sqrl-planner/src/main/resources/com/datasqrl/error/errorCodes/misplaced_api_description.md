The API version configures a GraphQL `schema` file and a `description` in `package.json`.
When the schema is configured, the schema file is the only source of the API description:
the compiler ignores `description` in `package.json`, so that the description is in one place.

Move the description into the `schema` block of the GraphQL schema file, and remove
`description` from `script.api.<version>` in `package.json`. The schema block description
becomes the GraphQL schema description, the OpenAPI `info.description`, and the MCP server
instructions.

Before, in `package.json`:

```json
"api": {
  "v1": {
    "schema": "api/schema.v1.graphqls",
    "description": "Bookings API. A Booking links one User to one Listing for a date range."
  }
}
```

After, in `api/schema.v1.graphqls`:

```graphql
"""
Bookings API. A Booking links one User to one Listing for a date range.
"""
schema {
  query: Query
  mutation: Mutation
}
```

List the root types that the schema defines: `query`, plus `mutation` and `subscription`
when the schema has them. If the file already has a `schema` block, add the description in
front of it.
