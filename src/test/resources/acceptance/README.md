# Acceptance and regression tests of the queries

These tests answer two questions about the query service:

| Question | Test class | How |
|---|---|---|
| Does each type of query return what it is meant to return? | `QueryAcceptanceTest` | Compares the nodes, edges and query nodes of a result with ones worked out by hand |
| Did a change in the code change any result? | `QueryRegressionTest` | Compares the whole result with the one stored in `expected/` |

Both are in `src/test/java/org/ndexbio/acceptance`. They start the service as it
is deployed, on a free port, and send it the HTTP requests the NDEx server
sends. Queries are made with node ids, so Solr is not needed. They run with the
other unit tests:

```bash
mvn test
mvn test -Dtest='QueryAcceptanceTest,QueryRegressionTest'
```

## Networks

A network is a directory in `src/test/resources`, named by its id, with the
aspect files in `aspects` (CX1) and `aspects_cx2` (CX2), as on an NDEx server.
`SampleNetwork` gives each one a name.

| Name | Directory | Formats | What it is for |
|---|---|---|---|
| `query-modes` | `5d186918-4dfd-11ef-a7fd-005056ae23aa` | CX1, CX2 | The example network of the "Network Query Modes" help of the NDEx web application. Has node coordinates and visual properties |
| `traversal` | `2f3cc7a5-748c-43b3-86f0-1935f95a1d22` | CX1, CX2 | Self loops, parallel edges, a node without edges, a second component, and nodes 1, 2 and 3 steps from a query node |
| `annotated` | `2bed276f-fa40-4111-ba05-39164beaa0c8` | CX1, CX2 | Attributes of every data type, citations, supports, function terms, visual properties of single nodes and edges, and the provenance of an earlier query |
| `nodes-only` | `d3442940-609f-456e-b09e-4a3ba2cd60d5` | CX1, CX2 | Two nodes and no edges aspect |
| `querynode-attributes` | `bfd99378-850a-4709-b432-f47c99b3c44d` | CX2 | `query-modes` with `querynode` and `querynode(1)` node attributes left by earlier queries |
| `node-supports` | `103790ba-e883-47b0-a980-d7e18271dc2a` | CX2 | `query-modes` with supports linked to three nodes |
| `no-node-declarations` | `e26de1e2-687e-46dc-b97d-761dae861dff` | CX2 | `query-modes` whose nodes have no attributes: `attributeDeclarations` has no `nodes` entry |
| `no-declarations` | `37ce09a2-5339-4aa8-9bb6-e6e762388b3c` | CX2 | `query-modes` without any attribute: there is no `attributeDeclarations` aspect |

`query-modes` is a copy of the directory an NDEx server wrote for that network.
The other networks were written by hand in the same form. They are not exports
of a server.

### The example network

Nodes A, B, C, D, E and F, joined by A-B, A-C, A-F, B-C, B-E, B-F, C-D and C-F.
The help of the NDEx web application explains the queries on it:

| Query | Query nodes | Nodes returned | Edges returned |
|---|---|---|---|
| Neighborhood | B | A, B, C, E, F | A-B, A-C, A-F, B-C, B-E, B-F, C-F |
| Adjacent | B | A, B, C, E, F | A-B, B-C, B-E, B-F |
| Direct | A, B | A, B | A-B |
| Interconnect | A, B | A, B, C, F | A-B, A-C, A-F, B-C, B-F, C-F |

`QueryAcceptanceTest` checks these four first. The comments in that class
describe the `traversal` and `annotated` networks and what is expected of each
query on them.

## Expected results

`expected/<network>/<query>.<format>.json` holds the result of one query, for
example `expected/query-modes/neighborhood-1step-B.cx2.json`. The list of
queries is `QueryRegressionTest.cases()`.

The stored results are what the service returned when they were recorded. They
say what the result was, not that it was right. See
[Recorded behaviour that differs from the documentation](#recorded-behaviour-that-differs-from-the-documentation).

### What is compared

Everything in the result, after putting it in an order that does not depend on
the run:

- the fragments of an aspect are merged, and the aspects are ordered by name;
- the elements of an aspect are ordered by id, and the entries of the metadata by name;
- the fields of an object are ordered by name.

The service writes these in the order of the file system or of a hash table,
which carries no meaning in CX. The order of the values of a list attribute is
kept. Each file is a JSON document with one element per line, so a failing test
shows the elements that differ.

What the order does mean is checked on the document as the service sent it,
when a result is read (`CxResult`): the document is complete JSON, it starts
with the number verification (CX1) or the descriptor (CX2) followed by the
metadata, it ends with a status, and in CX2 `attributeDeclarations` comes
before `nodes`, `edges` and `networkAttributes`.

A result that is a success also has to agree with itself, which is checked at
the same place for every result that a test reads:

- the source and target of an edge are nodes of the result;
- an attribute, citation link, support link, function term or visual property
  of a single node or edge belongs to a node or edge of the result, and a
  linked citation or support is in the result, as is the citation of a support;
- an element count in the metadata is the number of elements of that aspect,
  and no element has an id above the id counter of its aspect.

So a query that leaves something behind for a node it did not return, or
counts one, fails every test that runs it, whatever else the test checks.
`CxResultTest` has a document for each of these that has to be rejected.

### When a test fails

The failure shows the stored result and the new one. If the change is not
intended, the code change has altered that query. If it is intended, review
every difference and record the results again:

```bash
mvn test -Dtest=QueryRegressionTest -DupdateExpected=true
git diff src/test/resources/acceptance/expected
```

Recording rewrites every file and deletes the files that no case reads, so the
diff is the complete list of results that changed. Commit it with the code
change.

## Adding a query

Add it to `QueryRegressionTest.cases()`, record the results as above, and check
the new files before committing them. A query node is given by its name in the
network. The name `unknown` (`SampleNetwork.UNKNOWN_NODE`) stands for a node id
that no network has, for queries on ids that are not in the network. If the query shows a rule that no test in
`QueryAcceptanceTest` covers, add a test there with the nodes and edges it
should return.

## Adding a network

1. Put its directory in `src/test/resources`, with `aspects_cx2` and, if the
   network is also to be queried in CX1, `aspects`. For a network that is on an
   NDEx server, copy both directories from the server's data directory
   (`/opt/ndex/data/<network id>`). The service reads nothing else from the
   network's directory.
2. Add it to `SampleNetwork`, with the names and ids of the nodes that queries
   will start from.
3. Add its queries to `QueryRegressionTest.cases()` and record the results.

On an NDEx server some files in `aspects_cx2` are links to files in `aspects`.
A link that points to `/opt/ndex/data` does not resolve in the repository. That
is harmless for an aspect the CX2 queries do not copy, such as `cyTableColumn`
in `query-modes`, but an aspect they do read (`citations`, `supports`,
`functionTerms` and the aspects that link them to nodes and edges) has to be
copied as a file.

## Recorded behaviour that differs from the documentation

- **In CX1, `prov:wasGeneratedBy` has a different form for two query types.**
  `docs/api.md` gives one pattern for both formats. CX2 results follow it. In
  CX1 a direct query writes `NDEx Direct Query/v1.1 (Query terms="...")`,
  without the depth, and an interconnect query writes
  `NDEx Interconnect Query/v1.1 (Query="...")`.

The differences between CX1 and CX2 results that `docs/api.md` does list, such
as the network name and the missing `cartesianLayout` in CX1, are recorded as
they are too.
