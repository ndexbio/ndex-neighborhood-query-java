# Design

This document explains how the NDEx Neighborhood Query service is built: where
it sits in NDEx, what data it reads, how a request is processed, and how each
query type works. For the HTTP interface, see the [API reference](api.md).

It describes version 1.2.0-SNAPSHOT.

## Purpose

NDEx stores networks that can have millions of edges. Users often want only the
part of a network around a few genes or proteins. This service produces that
part: given a network and a set of query nodes, it returns a smaller network in
CX or CX2 format.

It runs as a separate process from the NDEx REST server, so the file scanning
that a query needs happens outside the main server.

## Context

```mermaid
flowchart LR
    client[Client] -->|HTTPS, authenticated| ndex[NDEx REST server<br/>ndex-rest]
    ndex -->|HTTP, no authentication| svc[Neighborhood Query service<br/>this repository]
    svc -->|search terms to node ids| solr[(Solr<br/>one core per network)]
    svc -->|reads aspect files| disk[(NDEx data directory)]
    ndex -->|writes| disk
    ndex -->|writes| solr
```

- **Clients never call this service directly.** The NDEx REST server checks that
  the user may read the network, then forwards the query. It finds this service
  through its `NeighborhoodQueryURL` property.
- **This service only reads.** The NDEx REST server writes the network files and
  the Solr indexes; this service never changes them.
- **There is no authentication here.** Anyone who can reach the port can read
  any network on disk, so the service must be reachable only from the NDEx
  server.

## Components

All classes are in the `org.ndexbio` package.

| Class | Responsibility |
|---|---|
| `App` | Entry point. Reads the system properties, sets the data directory, and starts the embedded Jetty server with the RESTEasy servlet mounted at `/query` |
| `BuildInfo` | The version, commit and branch of the build, read from `build.properties`, which Maven fills in. `/status` reports them with the process id, so that a deployment can check which build runs |
| `NeighborhoodQueryApplication` | JAX-RS application. Registers the resource and the two exception mappers |
| `MessageResource` | The REST endpoints. Resolves the starting nodes, starts a writer thread, and returns the stream |
| `NetworkQueryManager` | The query engine. One instance per request. Reads aspect files and writes the result network |
| `SingleNetworkSolrIdxManager` | Wraps the Solr client for one network's core |
| `DefaultExceptionMapper`, `BadRequestExceptionMapper`, `ObjectNotFoundExceptionMapper` | Turn exceptions thrown before streaming starts into JSON error responses |
| `NdexDefaultResponseFilter` | Adds CORS headers. It is not registered in `NeighborhoodQueryApplication`, so it is not active |

The shared data model (CX and CX2 element classes, `AspectIterator`, the CX
writers, `SimplePathQuery`) comes from the
[ndex-object-model](https://github.com/ndexbio/ndex-object-model) library.

## Data

### Network files

The NDEx REST server stores each network as one directory under the data
directory (default `/opt/ndex/data/`):

```
/opt/ndex/data/<network-uuid>/
    aspects/        CX1: one file per aspect (nodes, edges, nodeAttributes, ...)
    aspects_cx2/    CX2: one file per aspect (nodes, edges, attributeDeclarations, ...)
```

- Each file is a JSON array holding the elements of one aspect.
- Aspects that CX2 does not define, such as citations and supports, appear in
  `aspects_cx2/` as symbolic links to the files in `aspects/`.
- This service decides which aspects a network has by listing the directory. It
  does not read a metadata file.

A CX1 query reads from `aspects/`; a CX2 query reads from `aspects_cx2/`.

### Solr indexes

The NDEx REST server creates one Solr core per network, named after the network
id, that indexes the network's nodes. This service queries it to turn search
terms into node ids. It uses the `edismax` parser over the fields `nodeName`,
`represents`, `alias` and `text`, and asks only for the `id` field.

The Solr URL is fixed at `http://localhost:8983/solr`.

## Request flow

```mermaid
sequenceDiagram
    participant C as NDEx REST server
    participant R as MessageResource
    participant S as Solr
    participant W as Writer thread
    participant Q as NetworkQueryManager
    participant D as Aspect files

    C->>R: POST /network/{id}/query
    R->>D: is the aspect directory there? If not, 404
    alt nodeIds given
        R->>R: use nodeIds
    else searchString given
        R->>S: search terms
        S-->>R: node ids
    end
    R->>W: start, with the write end of a pipe
    R-->>C: 200, body = read end of the pipe
    W->>Q: run query
    loop each pass
        Q->>D: stream an aspect file
        Q-->>C: write result fragments
    end
    Q-->>C: status element
    W->>W: close pipe
```

1. `MessageResource` receives the request. If the network has no aspect
   directory for the format of the result, it returns `404`. Otherwise it works
   out the starting node ids: the `nodeIds` from the body if present, otherwise
   a Solr search with `searchString`.
2. If there are no starting nodes, it returns an empty network at once, in
   the format of the result.
3. Otherwise it creates a pipe, starts a new thread that will write the result
   into the pipe, and returns the read end of the pipe as the response body.
4. The writer thread creates a `NetworkQueryManager` and runs the query. The
   result is written as it is produced.
5. The thread closes the pipe when the query ends, which ends the response.

### Why a pipe and a thread

The result can be large, so it is never held in memory as a whole. The query
code writes to an `OutputStream`, while a JAX-RS response body is read from an
`InputStream`; the pipe connects the two. The pipe's buffer is small, so the
writer blocks when the client reads slowly.

### Consequence for error handling

The `200` status is sent at step 3, before the query has run. Anything that goes
wrong afterwards cannot change the status:

- An edge-limit error is written into the result as a failed status element.
- An exception in the query is also written into the result as a failed status
  element. `Cx1ResultWriter` and `Cx2ResultWriter` keep track of how far the
  document has got, so `NetworkQueryManager` can close what is open and end
  the document wherever the query fails. The writer thread logs the exception.
  Only when the pipe itself can't be written to does the response simply end.

This is why `MessageResource` checks that the network is on disk before step 3:
it is the one failure that can be found, and reported as `404`, while the
status can still be chosen.

Callers therefore have to check the status element at the end of the document
rather than the HTTP status. See the [API reference](api.md#errors-and-special-cases).

## Query engine

### Streaming aspect files

`NetworkQueryManager` never loads a network into memory. It reads each aspect
file as a stream with `AspectIterator`, one element at a time, and writes the
elements it wants straight to the output.

What it keeps in memory is the set of node ids and edge ids in the result, so
memory use grows with the size of the result, not the size of the network. The
interconnect query is the exception: it also holds every edge that touches a
query node.

The cost is in reading. Every step of a query is a full pass over the edges
file, so query time grows with the number of edges in the network and with
`searchDepth`.

### Neighborhood and adjacent

Used by `/query`. `neighbourhoodQuery` (CX1) and `neighbourhoodQueryCX2`.

1. Start with the query nodes as the frontier.
2. Repeat `searchDepth` times: scan the edges file; for every edge not yet
   taken that touches a frontier node, write the edge and add its other end to
   the result. The nodes added in this pass become the next frontier.
3. Scan the nodes file and write the result nodes.
4. For a neighborhood query only: scan the edges file once more and write every
   remaining edge whose two ends are both in the result.

The adjacent query (`directOnly` = true) skips step 4, so it returns only the
edges that were followed outward from the query nodes.

Edges are written before nodes, and for a neighborhood query the edges come in
two fragments. Both CX formats allow an aspect to be split into fragments.

### Direct

Used by `/interconnectquery` when `searchDepth` is less than 2.
`directConnectQuery` and `directConnectQueryCX2`.

1. Scan the nodes file and write the query nodes.
2. Scan the edges file and write every edge whose two ends are both query nodes.

### Interconnect

Used by `/interconnectquery` when `searchDepth` is 2 or more.
`oneStepInterConnectQuery` and `oneStepInterConnectQueryCX2`.

The goal is to find the nodes that link two query nodes together.

1. Scan the edges file once. Keep every edge that touches a query node. For
   each node at the other end of such an edge that is not itself a query node,
   record which query nodes it is connected to.
2. Drop every such node that is connected to only one query node, together with
   its edges. What remains are the linking nodes.
3. Write the kept edges.
4. Scan the edges file again and write the edges that run between two linking
   nodes.
5. Scan the nodes file and write the query nodes and the linking nodes.

The result is the query nodes, the linking nodes, and every edge among them.

Example, on the test network with query nodes A and B: C and F are each
connected to both A and B, so they are linking nodes. E is connected only to B,
so it is dropped.

### Filtered direct query

`filteredDirectQueryCX2` is a variant of the direct query written for HiView.
It can rank edges by an attribute and keep the top N, using `EdgeFilter` from
`ndex-object-model`. It adds a `parentNetworkModificationTime` network attribute
and does not flag query nodes.

It is a public method but no endpoint in this repository calls it.

### Building the result network

After the nodes and edges, the query writes the rest of the network, keeping
only what belongs to a returned node or edge.

- **Attributes.** Node and edge attributes of returned elements. In CX2 they
  are part of the node and edge objects; in CX1 they are separate aspects.
- **Linked aspects.** Function terms, citations and supports. A support is kept
  only if a returned node or edge refers to it. A citation is kept if a returned
  node or edge refers to it, or if a support that is kept does. The citations
  are written last, after the supports.
- **Visual properties.** Network-wide styles are copied as they are. Styles that
  apply to a single node or edge are kept only for returned elements.
- **Network attributes.** Copied, with the changes below.

The service marks the result so that it can be told apart from the original:

- The network name gets a prefix naming the query type.
- `prov:wasDerivedFrom` holds the id of the queried network, and
  `prov:wasGeneratedBy` describes the query. Any existing values of these two
  attributes are replaced.
- Query nodes get the node attribute `querynode` = true. If the network already
  has a `querynode` attribute, it is renamed first and a note is added in the
  `NDEx_Query_Comments` network attribute.

The exact names and the differences between CX1 and CX2 are listed in the
[API reference](api.md#what-the-service-adds-to-the-result).

### Edge limit

A caller can cap the number of edges with `edgeLimit`. Edges are counted as
they are found, and when the count passes the limit the query does one of two
things, chosen by `errorWhenLimitIsOver`:

- **Truncate.** Stop collecting edges, finish the result with what has been
  found, and add the network attribute `EdgeLimitExceeded`.
- **Error.** Stop and end the document with a failed status element.

The interconnect query applies the limit after step 2, when it knows how many
edges it kept. In truncate mode it keeps the first `edgeLimit` of them and
rebuilds the node set from those edges.

### CX1 and CX2 code paths

Each query type is implemented twice, once per format, with separate methods
for the shared tail (`writeOtherAspectsForSubnetwork` and
`writeOtherAspectsForSubnetworkCX2`). The two paths follow the same algorithm
but are separate code, and they have drifted apart in places; the API reference
lists the visible differences.

## Design decisions and limitations

| Decision | Benefit | Limitation |
|---|---|---|
| Separate service with no authentication | Queries run outside the main server, which has already checked permissions | Must be protected by the network; any caller can read any network |
| Stream aspect files instead of loading a graph | Memory use does not grow with network size | Each query step is a full scan of the edges file; there is no index on edges |
| One new thread per request | Simple way to feed a streamed response | No thread pool and no limit on concurrent queries |
| Status sent before the query runs | The result can be streamed | Failures during a query cannot be reported through the HTTP status |
| Aspect list taken from the directory listing | No dependency on a metadata file | The directory has to be checked before the `200` is sent, and a directory that disappears after the check fails the query |
| Data directory held in a static field | Set once at startup | One data directory per process; tests have to set and restore it |
| Solr URL hard-coded | Nothing to configure when Solr is on the same host | Cannot point at another Solr without a code change |
| Separate CX1 and CX2 implementations | Each format is written with its own writer and element classes | Fixes have to be made twice; behaviour differs between formats |

The benefits above are what each choice provides today. The original reasons
were not recorded, so treat this table as a description, not a history.

## Testing

- `NetworkQueryManagerTest` runs queries against the small networks in
  `src/test/resources` and checks the nodes, edges and attributes of the result.
- `SingleNetworkSolrIdxManagerTest` tests the Solr wrapper with a mocked client.
- The REST layer has no tests yet.

Pull requests are built and tested by GitHub Actions with `mvn verify`. Planned
testing work is tracked in issues
[#7](https://github.com/ndexbio/ndex-neighborhood-query-java/issues/7),
[#8](https://github.com/ndexbio/ndex-neighborhood-query-java/issues/8),
[#9](https://github.com/ndexbio/ndex-neighborhood-query-java/issues/9) and
[#10](https://github.com/ndexbio/ndex-neighborhood-query-java/issues/10).
