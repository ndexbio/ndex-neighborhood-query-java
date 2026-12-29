# API reference

This page describes the HTTP interface of the NDEx Neighborhood Query service
as it behaves in version 1.2.0-SNAPSHOT. The examples and the error table were
recorded by running the service against the test network in
`src/test/resources`.

- **Base URL:** `http://<host>:8284/query/v1` (the port is configurable, see the
  [README](../README.md))
- **Authentication:** none. The service is meant to be reachable only from the
  NDEx server, which checks permissions before calling it.
- **Caller:** the NDEx REST server ([ndex-rest](https://github.com/ndexbio/ndex-rest))
  finds this service through its `NeighborhoodQueryURL` property, for example
  `NeighborhoodQueryURL=http://localhost:8284/query/v1/network/`.

## Endpoints

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/status` | Health check |
| `POST` | `/network/{networkId}/query` | Neighborhood and adjacent queries |
| `POST` | `/network/{networkId}/interconnectquery` | Direct and interconnect queries |

## GET /status

Returns `200` with the build that is running:

```json
{"status":"online","version":"1.2.0-SNAPSHOT","commit":"820a7f7c0d1e4b5a9f3e2d1c0b9a8f7e6d5c4b3a","branch":"develop","buildTime":"2026-12-23T23:06:32Z","pid":"48213"}
```

| Field | Value |
|---|---|
| `status` | Always `online` |
| `version` | The version in `pom.xml` |
| `commit` | The commit the jar was built from. `unknown` for a jar that CI did not build |
| `branch` | The branch CI built it from, or `unknown` |
| `buildTime` | When the jar was built, in UTC |
| `pid` | The process id of the service |

A deployment can use `commit`, `branch` and `buildTime` to check that the build
it installed is the one answering, and `pid` to check that the answer comes from
the process it started and not from another one that holds the port.

## POST /network/{networkId}/query

Returns the part of a network around a set of query nodes.

| Parameter | In | Type | Default | Meaning |
|---|---|---|---|---|
| `networkId` | path | UUID | required | The network to query |
| `outputCX2` | query | boolean | `false` | Return CX2 instead of CX1 |
| `preserveCoordinates` | query | boolean | `false` | Keep node coordinates in CX2 output |

The body is a [query object](#query-object). `directOnly` selects the query type:

| `directOnly` | Query type | Nodes returned | Edges returned |
|---|---|---|---|
| `false` | Neighborhood | Every node within `searchDepth` steps of a query node | Every edge between two returned nodes |
| `true` | Adjacent | Same as neighborhood | Only the edges followed to reach those nodes |

## POST /network/{networkId}/interconnectquery

Returns the connections among a set of query nodes.

| Parameter | In | Type | Default | Meaning |
|---|---|---|---|---|
| `networkId` | path | UUID | required | The network to query |
| `outputCX2` | query | boolean | `false` | Return CX2 instead of CX1 |
| `preserveCoordinates` | query | boolean | `false` | Keep node coordinates in CX2 output |

The body is a [query object](#query-object). `searchDepth` selects the query type:

| `searchDepth` | Query type | Nodes returned | Edges returned |
|---|---|---|---|
| less than 2 | Direct | The query nodes only | Every edge between two query nodes |
| 2 or more | Interconnect | The query nodes, plus every node directly connected to two or more different query nodes | Every edge between two returned nodes |

`directOnly` is ignored by this endpoint.

## Query object

```json
{
  "searchString": "TP53 MDM2",
  "nodeIds": [157, 165],
  "searchDepth": 1,
  "edgeLimit": 0,
  "errorWhenLimitIsOver": false,
  "directOnly": false
}
```

| Field | Type | Default | Meaning |
|---|---|---|---|
| `nodeIds` | array of integers | none | Node ids to start from. When this field is present, even as an empty array, Solr is not used |
| `searchString` | string | none | Search terms, used only when `nodeIds` is absent. The terms are looked up in the network's Solr index to find the starting nodes |
| `searchDepth` | integer | `0` | Number of steps. With the default of `0`, `/query` returns only the query nodes and no edges |
| `edgeLimit` | integer | `0` | Maximum number of edges in the result. `0` means no limit. See [Edge limit](#edge-limit) |
| `errorWhenLimitIsOver` | boolean | `false` | What to do when the limit is passed: `true` ends the result with an error, `false` returns a truncated result |
| `directOnly` | boolean | `false` | Used by `/query` only. `true` selects the adjacent query |

One of `nodeIds` or `searchString` is required.

### How search terms are resolved

- Commas outside double quotes are replaced with spaces.
- The string is sent to Solr as an `edismax` query over the fields `nodeName`,
  `represents`, `alias` and `text`, in the core named after the network id.
- At most 1,000,000 matching node ids are used.

## Response

A successful query returns `200` with content type `application/json`. The body
is a CX1 document by default, or a CX2 document when `outputCX2=true`. It is
streamed while the query runs.

The HTTP status is sent before the query finishes, so it does not tell you
whether the query succeeded. **Always check the last element of the document.**

| Format | Last element on success |
|---|---|
| CX1 | `{"status":[{"error":"","success":true}]}` |
| CX2 | `{"status":[{"success":true}]}` |

A result that is not complete ends with a failed status instead. See
[Edge limit](#edge-limit) and [Failures while the query runs](#failures-while-the-query-runs).

### What the service adds to the result

| Addition | CX1 | CX2 |
|---|---|---|
| Network name | `<Type> query result on network - <original name>` | `<Type> query on network - <original name>` |
| `prov:wasDerivedFrom` network attribute | The id of the queried network | Same |
| `prov:wasGeneratedBy` network attribute | For example `NDEx Neighborhood Query/v1.1 (Depth=1; Query terms="...")` | Same pattern |
| `querynode` node attribute, `true` on the query nodes | All query types | All query types |
| `EdgeLimitExceeded` network attribute, when the result was truncated | String `"true"` | Boolean `true` |
| `NDEx_Query_Comments` network attribute, when an existing `querynode` attribute was renamed | Present | Present |

`<Type>` is `Neighborhood`, `Adjacent`, `Direct` or `Interconnect`.

If the queried network already has a `querynode` node attribute, it is renamed
first. See [The querynode attribute](#the-querynode-attribute).

### The querynode attribute

Every result marks the nodes the query started from with the node attribute
`querynode` set to `true`. The name is all lowercase and is matched exactly, so
an attribute called `queryNode` is treated as an ordinary attribute.

A network can already have a `querynode` attribute, usually because it is a
saved query result. In that case the service keeps the old values but moves
them to another name, so that in the result `querynode` always means "query
node of this query".

#### CX2

- The existing `querynode` attribute is renamed to `querynode(N)`, where `N` is
  the smallest number, starting at 1, that no node attribute is using yet. Its
  declaration (data type, default value, alias) and the values on all returned
  nodes move with it, whatever the data type.
- Attributes that are already called `querynode(1)`, `querynode(2)` and so on
  are left as they are.
- A new `querynode` attribute is declared as a boolean with the default `false`
  and set to `true` on the query nodes of this query.
- The network attribute `NDEx_Query_Comments` records the rename, for example:
  `All node attributes 'querynode' in your parenent network have been renamed to 'querynode(2)' in the query result.`

So after a query is run on a saved result, and again on the saved result of
that, the attributes read as follows:

| Query run on | `querynode` | `querynode(1)` | `querynode(2)` |
|---|---|---|---|
| The original network | Query nodes of query 1 | | |
| The saved result of query 1 | Query nodes of query 2 | Query nodes of query 1 | |
| The saved result of query 2 | Query nodes of query 3 | Query nodes of query 1 | Query nodes of query 2 |

`querynode` is always the current query. In this sequence, where the original
network has no `querynode` attributes and each result is saved unchanged, a
higher number is a more recent query. That does not hold in general, because
the rename takes the smallest unused number: if `querynode(1)` was removed from
a saved result and `querynode(2)` was kept, the next rename reuses
`querynode(1)`, which then holds a more recent query than `querynode(2)`.

#### CX1

CX1 results handle this more simply, and less completely:

- A `querynode` attribute is renamed to `_querynode` only when its data type is
  boolean and its value is `true`. There is no numbering.
- `querynode` attributes with any other value, such as `false` or a string, are
  left under the name `querynode`.
- `querynode` = `true` is then added to the query nodes of this query.
- The network attribute `NDEx_Query_Comments` is added when at least one
  attribute was renamed.

This leaves two gaps, listed under [Known issues](#known-issues): a node can end
up with two attributes of the same name, and the history of more than one
earlier query cannot be told apart. Use CX2 output when the queried network may
itself be a query result.

### What is copied from the queried network

Elements are kept only when they belong to a returned node or edge. A citation
is also kept when a returned support refers to it.

| Format | Aspects copied |
|---|---|
| CX1 | `nodes`, `edges`, `nodeAttributes`, `edgeAttributes`, `networkAttributes`, `cyVisualProperties`, `functionTerms`, `nodeCitations`, `edgeCitations`, `citations`, `nodeSupports`, `edgeSupports`, `supports`, `@context` |
| CX2 | `attributeDeclarations`, `nodes`, `edges`, `networkAttributes`, `visualProperties`, `nodeBypasses`, `edgeBypasses`, `visualEditorProperties`, `filterWidgets`, `functionTerms`, `nodeCitations`, `edgeCitations`, `citations`, `nodeSupports`, `edgeSupports`, `supports` |

Other aspects are not copied. In particular:

- CX1 results have no `cartesianLayout`, so they carry no node coordinates.
- CX2 results have node coordinates removed unless the coordinates parameter is
  set.
- The metadata at the start of the result lists every aspect of the queried
  network, including ones that are not copied.

## Edge limit

When `edgeLimit` is greater than `0` and the query finds more edges than that:

- **`errorWhenLimitIsOver` is `false` (default).** The result is truncated to
  `edgeLimit` edges and the nodes they connect. It ends with a success status
  and carries the `EdgeLimitExceeded` network attribute.
- **`errorWhenLimitIsOver` is `true`.** The result stops early and ends with a
  failed status. The HTTP status is still `200`.

| Format | Last element in error mode |
|---|---|
| CX1 | `{"status":[{"error":"EdgeLimitExceeded","success":false}]}` |
| CX2 | `{"success":false,"error":"EdgeLimitExceeded"}` |

Note that the CX2 error element is not wrapped in `"status"`.

## Failures while the query runs

A query can fail after the `200` has been sent, for example because an aspect
file of the network cannot be parsed. The result is then still one valid JSON
document. It keeps the elements that were written before the failure, and it
ends with a failed status:

| Format | Last element after a failure |
|---|---|
| CX1 | `{"status":[{"error":"<message>","success":false}]}` |
| CX2 | `{"success":false,"error":"<message>"}` |

The message is one of three sentences, followed by
`The result is incomplete. Reference: <8 hexadecimal digits>`:

| Failure | Message starts with |
|---|---|
| An aspect file is not valid JSON, or does not hold the elements of its aspect | `The query failed because an aspect file of the network could not be parsed.` |
| The aspect directory is gone, or an aspect file can't be read | `The query failed because the aspect files of the network could not be read.` |
| Anything else | `The query failed on the server with an internal error.` |

Nothing of the exception is in the message: no file path, no class name and no
value of the network. The exception and its stack trace are written to the log
of the service, in an `ERROR` line that has the same reference. To find out why
a query failed, search the log for the reference.

In a CX2 result, `visualEditorProperties` and `filterWidgets` are copied from
their files without being read as elements. Their files are checked before they
are copied, so a damaged one fails the query in the same way. Such a file has to
be one JSON list in UTF-8. A file in another encoding, such as UTF-16, counts as
damaged. A byte order mark at the start of a UTF-8 file is left out of the result.

The exception is when the result itself can no longer be written, for example
because the caller closed the connection. Then the document just stops.

## Errors and special cases

| Situation | HTTP status | Body |
|---|---|---|
| Request body is not valid JSON | `400` | Plain text: `Not able to deserialize data provided.` |
| Solr rejects the search string | `400` | [Error object](#error-object), with the error code `NDEx_Bad_Request_Exception` and Solr's message |
| `networkId` is not a UUID | `400` | Error object, with the error code `NDEx_Bad_Request_Exception` |
| Request body is missing | `400` | Error object, with the error code `NDEx_Bad_Request_Exception` |
| Request body has neither `nodeIds` nor `searchString` | `400` | Error object, with the error code `NDEx_Bad_Request_Exception` |
| `searchString` is used and Solr cannot be reached | `500` | Error object |
| Unknown path | `404` | Error object |
| Wrong HTTP method, for example `GET` on a query endpoint | `405` | Error object |
| `nodeIds` is empty, or the search matches no nodes | `200` | An [empty network](#empty-network), in the format of the result |
| Some of the `nodeIds` do not exist in the network | `200` | The result of the query on the other `nodeIds`. Nothing in it stands for the ids that do not exist |
| None of the `nodeIds` exist in the network | `200` | A valid result with no nodes and no edges |
| `networkId` is a valid UUID but the network is not on disk | `404` | Error object, with the error code `NDEx_Object_Not_Found_Exception` |
| The network is on disk, but not in the format of the result: `aspects` for CX1, `aspects_cx2` for CX2 | `404` | Error object, with the error code `NDEx_Object_Not_Found_Exception` |
| The query fails after streaming has started | `200` | A document that ends with a failed status, see [Failures while the query runs](#failures-while-the-query-runs) |

The network is checked before the starting nodes are looked up. So when the
request body was read as a query object, a missing network is a `404` whether
the body has `nodeIds` or a `searchString`, and Solr is not asked. The check
comes after the body is read: a body that is not valid JSON, is missing, or has
neither `nodeIds` nor `searchString` is a `400`, as in the rows above, also when
the network is missing.

### Empty network

A query that has no starting nodes is answered at once, without reading the
network, with a network that has no aspects. It is a document of the format of
the result:

| Format | Body |
|---|---|
| CX1 | `[ { "numberVerification" : [ { "longNumber" : 281474976710655 } ] }, { "metaData" : [ { "consistencyGroup" : 1, "elementCount" : 0, "idCounter" : 0, "name" : "nodes", "version" : "1.0" }]},{ "status": [{ "error": "","success": true} ]}]` |
| CX2 | `[{"CXVersion":"2.0","hasFragments":false},{"metaData":[]},{"status":[{"success":true}]}]` |

It has none of [what the service adds to a result](#what-the-service-adds-to-the-result).
A query on `nodeIds` that do not exist in the network is not answered this way:
it runs, and its result has the name, the provenance and the visual properties
of a result, with no nodes and no edges.

### Error object

The NDEx error format, as defined by `NDExError` in `ndex-object-model`. Stack
traces are written to the log of the service and are not part of the response:

```json
{
  "errorCode": "NDEx_Bad_Request_Exception",
  "message": "Invalid network id: not-a-uuid",
  "threadId": "18",
  "timeStamp": "2026-12-08 13:57:19,494"
}
```

## Examples

The network id below is the test network in `src/test/resources`. It has six
nodes, A to F. To try these, start the service with
`-Dndex.fileRepoPrefix=<repo>/src/test/resources/`.

One-step neighborhood of node B (id 157), as CX2:

```bash
curl -X POST 'http://localhost:8284/query/v1/network/5d186918-4dfd-11ef-a7fd-005056ae23aa/query?outputCX2=true' \
  -H 'Content-Type: application/json' \
  -d '{"nodeIds":[157],"searchDepth":1}'
```

What each query type returns on that network:

| Request | Nodes | Edges |
|---|---|---|
| `/query`, `nodeIds` B, `searchDepth` 1 | A, B, C, E, F | 7 |
| `/query`, `nodeIds` B, `searchDepth` 1, `directOnly` true | A, B, C, E, F | 4 |
| `/interconnectquery`, `nodeIds` A and B, `searchDepth` 1 | A, B | 1 |
| `/interconnectquery`, `nodeIds` A and B, `searchDepth` 2 | A, B, C, F | 6 |

In the last row, C and F are each connected to both A and B. E is connected
only to B, so it is left out.

## Known issues

These are behaviours of the current version that a client has to work around.
They are documented here so the reference matches the service.

- **CX1 results can contain duplicate `querynode` attributes.** When the queried
  network already has `querynode` or `_querynode` node attributes, a node in a
  CX1 result can carry two `querynode` attributes (an old `false` and the new
  `true`) or two `_querynode` attributes. CX2 results do not have this problem.
- **No CORS headers are sent.** The service cannot be called directly from a
  browser on another origin.
- **A debug endpoint is exposed.** `POST /mytest` prints the request body to
  the log and returns `abc`.
