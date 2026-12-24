[ndex]: https://www.ndexbio.org
[ndex-rest]: https://github.com/ndexbio/ndex-rest
[ndex-object-model]: https://github.com/ndexbio/ndex-object-model
[nexus]: https://nrnb-nexus.ucsd.edu
[jetty]: http://eclipse.org/jetty/
[resteasy]: https://resteasy.dev
[solr]: https://solr.apache.org
[maven]: https://maven.apache.org/
[java]: https://www.oracle.com/java/index.html
[make]: https://www.gnu.org/software/make

# NDEx Neighborhood Query REST Service

A small REST service that extracts a subnetwork around a set of query nodes
from a network stored in [NDEx][ndex]. It reads the network's aspect files from
disk, runs the query, and streams the result back as CX or CX2. It is built on
[RESTEasy][resteasy] and an embedded [Jetty][jetty] server.

The [NDEx REST server][ndex-rest] calls this service to answer its network
query requests. The service has **no authentication or permission checks**, so
it must only be reachable from the NDEx server and never exposed publicly.

- [API reference](docs/api.md): endpoints, parameters, responses and errors
- [Design document](docs/design.md): architecture, data model and query algorithms

## Query types

| Query type | Returns | Endpoint | Settings |
|---|---|---|---|
| Neighborhood (1-step, 2-step) | Nodes within N steps of the query nodes, and every edge among them | `/query` | `searchDepth` = N |
| Adjacent (1-step, 2-step) | The same nodes, with only the edges followed to reach them | `/query` | `searchDepth` = N, `directOnly` = true |
| Direct | The query nodes and the edges among them | `/interconnectquery` | `searchDepth` = 1 |
| Interconnect | The query nodes, the nodes linked to two or more of them, and every edge among them | `/interconnectquery` | `searchDepth` = 2 |

Query nodes are given either as node ids or as search terms that are looked up
in the network's [Solr][solr] index.

## Requirements

To build:

* [Java][java] 17 or later (JDK)
* [Maven][maven] 3.6 or later
* [Make][make] (optional)

To run:

* Java 17 or later
* The NDEx data directory, holding the aspect files of each network
* A [Solr][solr] server holding the per-network node indexes created by the
  NDEx server. It is needed only for queries that use search terms.

The build downloads [ndex-object-model] from the [NRNB Nexus][nexus]
repository, which is configured in `pom.xml`.

## Building

```Bash
git clone https://github.com/ndexbio/ndex-neighborhood-query-java.git
cd ndex-neighborhood-query-java
mvn clean install
```

This runs the tests and creates the runnable jar
`target/NDExQuery-<VERSION>.jar`.

## Running

```Bash
mkdir logs
java -jar target/NDExQuery-<VERSION>.jar
```

The service listens on port 8284. Check that it is up, and which build it is,
with:

```Bash
curl http://localhost:8284/query/v1/status
```

If the service cannot start, for example because the port is in use, it ends
with exit code 1.

Console output is written to `logs/queries_<date>.log` in the directory the
service is started from. The service does not start if the `logs` directory is
missing.

### Configuration

| Setting | Default | How to change |
|---|---|---|
| Port | `8284` | `-Dndex.queryport=<port>` |
| Data directory | `/opt/ndex/data/` | `-Dndex.fileRepoPrefix=<path>/` (keep the trailing slash) |
| Solr URL | `http://localhost:8983/solr` | Not configurable at runtime |

System properties must come before `-jar` on the command line:

```Bash
java -Dndex.queryport=9000 -Dndex.fileRepoPrefix=/data/ndex/ -jar target/NDExQuery-<VERSION>.jar
```

The NDEx REST server finds this service through its `NeighborhoodQueryURL`
property, for example
`NeighborhoodQueryURL=http://localhost:8284/query/v1/network/`.

### Deployment

The jar of `develop` or of `master` is published when somebody asks for it. A
merge does not publish anything. To ask, run the CI workflow by hand on the
branch: on GitHub under Actions, CI, Run workflow, or with

```Bash
gh workflow run ci.yml --ref develop
```

The run builds and tests the branch as it is at that moment. Then it puts
`NDExQuery.jar` and `NDExQuery.jar.sha256` in the pre-release `build-develop` or
`build-master`, in place of the files of the build before. So there is one jar
per branch.

A deployment can rely on this:

- `GET /status` reports the build that is running and the process id of the
  service. See the [API reference](docs/api.md#get-status).
- The jar says what it was built from, in `org/ndexbio/build.properties`.
- The service ends with exit code 1 when it cannot start.

The tooling that installs a build on the NDEx servers is not in this
repository.

### Example query

This repository includes a small test network. Start the service against it:

```Bash
java -Dndex.fileRepoPrefix=$PWD/src/test/resources/ -jar target/NDExQuery-<VERSION>.jar
```

Then request the one-step neighborhood of node 157 as CX2:

```Bash
curl -X POST 'http://localhost:8284/query/v1/network/5d186918-4dfd-11ef-a7fd-005056ae23aa/query?outputCX2=true' \
  -H 'Content-Type: application/json' \
  -d '{"nodeIds":[157],"searchDepth":1}'
```

See the [API reference](docs/api.md) for all parameters.

## Development

| Task | Maven | Make |
|---|---|---|
| Run the tests | `mvn test` | `make test` |
| Run one test class | `mvn test -Dtest=NetworkQueryManagerTest` | |
| Coverage report | `mvn test jacoco:report` | `make coverage` |
| Build and install | `mvn clean install` | `make install` |
| Set the version | `mvn versions:set` | `make updateversion` |

The tests need no external services. `MessageResourceTests` calls the REST
endpoints over HTTP: it starts the embedded server on a free port, reads the
test networks in `src/test/resources` and replaces Solr with a fake.

Pull requests are built and tested by GitHub Actions
(`.github/workflows/ci.yml`), which runs `mvn verify`. The same build runs
after every merge into `develop` or `master`. Run by hand on one of those
branches, it also publishes the jar for [deployment](#deployment).

Development happens on the `develop` branch; open pull requests against it.

## License

BSD 3-Clause. See [LICENSE](LICENSE).
