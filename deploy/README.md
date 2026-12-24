# Deploying the query service

A server gets a new build with one command. Nobody builds a jar by hand or
copies one to a server.

```Bash
ssh -t <server> /path/to/the/service/deploy.sh develop      # the latest build of develop
ssh -t <server> /path/to/the/service/deploy.sh master       # the latest build of master
ssh -t <server> /path/to/the/service/deploy.sh --rollback   # the build that ran before the last deploy
ssh -t <server> /path/to/the/service/deploy.sh --status     # what is installed and what is running
```

This repository is public, so it has the mechanism and nothing about a
particular server. Host names, directories, user names and the files installed
on a server are kept elsewhere. Do not add them here.

## How it works

1. **CI builds the jar.** Every push to `develop` or `master`, which is what
   merging a pull request is, runs `mvn verify` in GitHub Actions. If the tests
   pass, the jar is published as the build of that branch.
2. **The server downloads it.** `deploy.sh <branch>` on the server downloads
   the build, checks it, installs it and restarts the service.
3. **systemd runs the service.** It stops the old process before it starts the
   new one, starts the service again if it dies, and starts it at boot.

CI never connects to a server, and a server needs no credentials to download a
build. That is why no secret and no server address is needed here.

### What is on GitHub

Each branch has one pre-release, `build-develop` or `build-master`, holding
`NDExQuery.jar` and `NDExQuery.jar.sha256`. A new build replaces the files, so
there is one jar per branch however many pull requests are merged, and nothing
to clean up. The tag of the pre-release only holds it in place. It does not move
and is not the commit of the build; the pre-release notes name that commit.

### What deploy.sh checks

| Check | If it fails |
|---|---|
| The branch is in `ALLOWED_BRANCHES` of this server | Nothing is changed |
| The jar matches its SHA-256 checksum | Nothing is changed |
| The jar can be looked into with the `jar` tool of the JDK. For a rollback, the previous jar can | Nothing is changed. A jar that cannot be read is never taken for one that has no branch |
| The jar says CI built it, and from the branch that was asked for | Nothing is changed |
| After the restart, the process that systemd started reports the commit and the branch of the new jar on `/status` within 30 seconds | The build that ran before is put back and the service restarted |
| The links `current.jar` and `previous.jar` can be changed | Nothing is changed, and the service is not restarted |
| The script runs to its end | If it is cut short after the switch, by a lost connection, Ctrl-C or an error, it puts the build that ran before back first. Nothing interrupts it while it does that |

`deploy.sh` ends with `0` when the build is running, `1` when nothing was
changed or the previous build is running again, and `2` when the service is
probably down.

If the build that CI published is the one installed, its jar is there with the
right checksum, and the service is running it, `deploy.sh` says so and does
nothing. You see this when you deploy before the CI run of your merge has
finished. Wait for the run to end and deploy again.

A build is a commit of a branch, built at some time. When `develop` and `master`
are at the same commit, their jars are two builds with two file names, and
`/status` says which one runs. When CI builds a commit a second time, that is
another build again: the name of a jar ends with the start of its checksum, and
a jar in `releases/` is never written over, so a new jar cannot take the place
of the one `previous.jar` points at.

**An answer on the port is not enough.** A jar that somebody started by hand
can hold the port and answer `/status`, with the right commit even. So the
script compares the `pid` in the answer with the process id systemd has for the
service, and only an answer from that process counts. For this the unit has to
start `java` itself, as the example does, not a script that starts it.

**A script that is killed leaves a note.** Before a link changes, the script
writes down in `.switch` which jar it is switching to and what the two links
point at, and it deletes that when the switch is over. A script that is cut
short by a signal puts things back itself. One that is killed outright, with
`kill -9`, cannot, and may leave the service down on a build that was never seen
running. The next run of `deploy.sh`, a deploy or a rollback, finds the note and
deals with it first: if the build that was being switched to runs, the switch
had got far enough; otherwise the links go back and the build that ran before
is started. `deploy.sh --status` says when there is such a note. A `--rollback`
that finds one stops after undoing it, because going back to what ran before is
what a rollback is for.

If the links cannot be put back, the note stays and the script stops there,
whatever it was asked to do, until a run can put them back. The links then do
not say which build ran, and a deploy on top of that would take the wrong jar
for it and could delete the right one.

**A rollback obeys `ALLOWED_BRANCHES` too.** `deploy.sh --rollback` refuses to go
back to a build of a branch the server does not accept, which can happen when
the setting was changed after that build was deployed. Two things are not held
to the setting: the jar a server had before its first deploy, which has no
branch, and the build that is put back when a deploy fails, because that only
restores what was running.

### What is on the server

```
/path/to/the/service/
    deploy.sh
    deploy.conf       settings of this server, such as the branches it accepts
    deploy.log        one line per deploy: when, who, which build, the outcome
    .switch           only while a switch is under way, or after a run was killed
    current.jar    -> releases/NDExQuery-1.2.0-SNAPSHOT-develop-820a7f7-3fa9c1d2.jar   (runs now)
    previous.jar   -> releases/NDExQuery-1.2.0-SNAPSHOT-develop-a973459-0b77e4a1.jar   (ran before)
    releases/         the last 5 jars, named after their version, branch, commit and checksum
    logs/             the logs of the service
```

## Setting up a server

Once per server, with `sudo`. The server needs a JDK, `curl`, `flock` and
`sha256sum`, and must be able to reach `https://github.com`.

Three files are specific to a server. Make them from the examples in this
directory, and keep them somewhere private, not here:

| File | From | Installed as |
|---|---|---|
| `ndex-query.service` | `ndex-query.service.example` | `/etc/systemd/system/ndex-query.service` |
| `ndex-query.sudoers` | `ndex-query.sudoers.example` | `/etc/sudoers.d/ndex-query` |
| `deploy.conf` | `deploy.conf.example` | `deploy.conf` in the directory of the service |

In `deploy.conf`, `ALLOWED_BRANCHES` says which builds the server takes. A
server that has `"master"` refuses a build of any other branch, whoever asks
for it.

With those three files and `deploy.sh` in the current directory on the server:

```Bash
APP=/path/to/the/service
RUN_AS=the-service-user

# The service, and the right of $RUN_AS to restart it
sudo install -o root -g root -m 0644 ndex-query.service /etc/systemd/system/ndex-query.service
sudo install -o root -g root -m 0440 ndex-query.sudoers /etc/sudoers.d/ndex-query
sudo visudo -cf /etc/sudoers.d/ndex-query
sudo systemctl daemon-reload
sudo systemctl enable ndex-query.service

# The deploy script and its settings
sudo install -o "$RUN_AS" -m 0755 deploy.sh "$APP/deploy.sh"
sudo install -o "$RUN_AS" -m 0644 deploy.conf "$APP/deploy.conf"

# The first build
"$APP/deploy.sh" develop
```

The sudoers file names `/usr/bin/systemctl`; check with `command -v systemctl`
that this is where it is.

### A server that already runs the service

To keep the jar that runs today as the build to go back to, hand it over to
systemd before the first deploy:

```Bash
cd "$APP"
sudo -u "$RUN_AS" mkdir -p releases
sudo -u "$RUN_AS" cp -p <the jar that runs> releases/NDExQuery-before-deploy-script.jar
sudo -u "$RUN_AS" ln -s releases/NDExQuery-before-deploy-script.jar current.jar

# Stop the process that runs now. This shows it, with its process id:
sudo ss -ltnp 'sport = :8284'
sudo kill <process id>

sudo systemctl start ndex-query.service
curl http://localhost:8284/query/v1/status
```

From then on the service must only be started by systemd. A process started by
hand holds the port, and the service cannot start.

## Using it

If the user who runs `deploy.sh` is not `RUN_AS`, the script switches to that
user with `sudo`, which may ask for a password. That is why the commands at the
top use `ssh -t`.

`/status` reports the build that is running:

```json
{"status":"online","version":"1.2.0-SNAPSHOT","commit":"820a7f7...","branch":"develop","buildTime":"2026-12-23T23:06:32Z","pid":"48213"}
```

The service itself is managed like any systemd service:

```Bash
systemctl status ndex-query        # is it running, and since when
sudo systemctl restart ndex-query
sudo journalctl -u ndex-query      # why it did not start
```

To update `deploy.sh` on a server after it changed here, install it again.

## When a deploy fails

`deploy.sh` prints the state of the service and the end of its log, and
`deploy.log` records the failure.

| Message | Cause |
|---|---|
| `Could not download ...` | CI has not published a build of that branch yet, or the server cannot reach GitHub |
| `The checksum of the downloaded jar is wrong` | Usually CI is replacing the build at that moment. Try again in a minute |
| `That build is already running` | Not a failure. CI has not finished the build of your merge |
| `Port ... is answered by a process that ndex-query.service did not start` | Someone started the jar by hand. Stop that process and deploy again |
| `Interrupted while switching to ...`, or `INTERRUPTED` in `deploy.log` | The deploy was cut short and put the previous build back. Deploy again |
| `a link in ... could not be changed` | `current.jar` or `previous.jar` could not be replaced: check the owner of the directory and the free space |
| `... cannot be read with .../jar` | The JDK in `JAVA_HOME` does not work, or the jar is damaged |
| `An earlier run of this script was cut off while switching to ...` | That run was killed. This run first puts back what ran before, or finds that the switch had finished |
| `The switch that was cut off could not be undone, so nothing else was done` | The links could not be put back. Find out why they cannot be changed (owner of the directory, free space), then run the script again |
| `releases/... is here already and is not the jar that was downloaded` | The file in `releases/` is damaged. Delete it and deploy again |
| `The previous build ... is a build of '...', which this server does not accept` | `ALLOWED_BRANCHES` was narrowed after that build was deployed. Deploy a build of an accepted branch instead |
| `sudo: a password is required` | The sudoers file is missing, or `systemctl` is not at `/usr/bin/systemctl` |
| `status=203/EXEC` in `systemctl status` | systemd cannot run the `java` in `ExecStart`. Check the path. With SELinux, run `sudo restorecon -R` on the directory of the JDK |

## Testing the deploy script

`deploy/test-deploy.sh <jar>` runs `deploy.sh` against a jar of the service in
a temporary directory: a first deploy, a second one, a wrong checksum, a build
that does not start, a rollback, a jar started by hand that holds the port, a
deploy that loses its connection or is killed, a link that cannot be changed and
more. It needs Linux. CI runs it on every build. On a Mac:

```Bash
mvn package -DskipTests
docker run --rm --init -v "$PWD":/repo:ro eclipse-temurin:21-jdk \
    bash /repo/deploy/test-deploy.sh /repo/target/NDExQuery-1.2.0-SNAPSHOT.jar
```
