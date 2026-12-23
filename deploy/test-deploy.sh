#!/bin/bash
#
# Tests deploy.sh with a jar of the service: test-deploy.sh target/NDExQuery-<version>.jar
#
# It sets up a server directory in a temporary directory, publishes builds into a
# directory that stands in for the GitHub releases, and replaces systemctl with a
# script that starts and stops the jar. Then it deploys, and checks what is
# installed and what answers on /status. Needs Linux, a JDK, curl and flock. CI
# runs it after the build. To run it on a Mac:
#
#   docker run --rm --init -v "$PWD":/repo:ro eclipse-temurin:21-jdk \
#       bash /repo/deploy/test-deploy.sh /repo/target/NDExQuery-<version>.jar

set -euo pipefail

[ $# -eq 1 ] && [ -f "$1" ] || { echo "usage: $0 <jar of the service>" >&2; exit 64; }
REAL_JAR=$(readlink -f "$1")
HERE=$(cd "$(dirname "$(readlink -f "${BASH_SOURCE[0]}")")" && pwd)
JAVA_HOME=${JAVA_HOME:-$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")}
PORT=${TEST_PORT:-18284}
PROPERTIES=org/ndexbio/build.properties

T=$(mktemp -d)
APP=$T/app          # the directory of the service on the "server"
PUBLISHED=$T/github # stands in for https://github.com/<repo>/releases/download
BUILDS=$T/builds
mkdir -p "$APP" "$PUBLISHED" "$BUILDS"

A=$(printf 'a%.0s' {1..40})
B=$(printf 'b%.0s' {1..40})
C=$(printf 'c%.0s' {1..40})
D=$(printf 'd%.0s' {1..40})
E=$(printf 'e%.0s' {1..40})

# ---------------------------------------------------------------- the stand-in for systemctl
cat > "$T/systemctl" <<SHIM
#!/bin/bash
pidfile=$APP/service.pid
running() {
	local pid
	pid=\$(cat "\$pidfile" 2> /dev/null) || return 1
	# A process that ended but was not collected yet still has an entry.
	[ -r "/proc/\$pid/status" ] && ! grep -q '^State:[[:space:]]*Z' "/proc/\$pid/status"
}
stop() {
	if running; then
		kill "\$(cat "\$pidfile")"
		while running; do sleep 0.1; done
	fi
	rm -f "\$pidfile"
}
start() {
	cd "$APP" && mkdir -p logs
	nohup "$JAVA_HOME/bin/java" -Dndex.queryport=$PORT -jar "$APP/current.jar" >> "$APP/console.out" 2>&1 &
	echo \$! > "\$pidfile"
}
case \$1 in
	restart) stop; start ;;
	stop) stop ;;
	is-active)
		if running; then state=active; else state=inactive; fi
		[ "\$2" = --quiet ] || echo \$state
		[ \$state = active ] || exit 3
		;;
	show) echo LoadState=loaded ;;
	status) if running; then echo "running, pid \$(cat "\$pidfile")"; else echo "not running"; tail -n 3 "$APP/console.out" 2> /dev/null; fi ;;
	*) echo "systemctl stand-in: unexpected \$*" >&2; exit 1 ;;
esac
SHIM
chmod +x "$T/systemctl"

cleanup() {
	"$T/systemctl" stop > /dev/null 2>&1 || true
	rm -rf "$T"
}
trap cleanup EXIT

cp "$HERE/deploy.sh" "$APP/deploy.sh"
write_conf() { # <allowed branches>
	cat > "$APP/deploy.conf" <<CONF
ALLOWED_BRANCHES="$1"
RUN_AS=
DOWNLOAD_BASE=file://$PUBLISHED
SYSTEMCTL=$T/systemctl
SUDO=
PORT=$PORT
JAVA_HOME=$JAVA_HOME
KEEP=2
START_TIMEOUT=20
CONF
}
write_conf "develop master"

# ---------------------------------------------------------------- builds

# Makes a copy of the jar that says it was built from the given commit and branch.
build() { # <name> <commit> <branch> [<base jar>]
	local dir=$T/properties.$1
	mkdir -p "$dir/$(dirname "$PROPERTIES")"
	printf 'version=9.9.9\ncommit=%s\nbranch=%s\ntime=2026-01-01T00:00:00Z\n' "$2" "$3" > "$dir/$PROPERTIES"
	if [ -n "${4:-}" ]; then
		cp "$4" "$BUILDS/$1.jar"
		"$JAVA_HOME/bin/jar" uf "$BUILDS/$1.jar" -C "$dir" "$PROPERTIES"
	else
		# No Main-Class: java -jar fails at once, like a build that cannot start.
		"$JAVA_HOME/bin/jar" cf "$BUILDS/$1.jar" -C "$dir" "$PROPERTIES"
	fi
}

# Publishes a build as the latest build of a branch, the way CI does.
publish() { # <name> <branch>
	mkdir -p "$PUBLISHED/build-$2"
	cp "$BUILDS/$1.jar" "$PUBLISHED/build-$2/NDExQuery.jar"
	(cd "$PUBLISHED/build-$2" && sha256sum NDExQuery.jar > NDExQuery.jar.sha256)
}

# ---------------------------------------------------------------- checks

FAILURES=0
step() { printf '\n=== %s\n' "$*"; }
fail() { printf 'FAIL: %s\n' "$*"; FAILURES=$((FAILURES + 1)); }
pass() { printf 'ok: %s\n' "$*"; }

# Runs deploy.sh and checks its exit code.
deploy() { # <expected exit code> <argument>
	local code=0
	"$APP/deploy.sh" "$2" > "$T/output" 2>&1 || code=$?
	sed 's/^/    | /' "$T/output"
	if [ "$code" -eq "$1" ]; then pass "deploy.sh $2 ended with $code"; else fail "deploy.sh $2 ended with $code, expected $1"; fi
}
says() { # <text expected in the output of the last deploy>
	if grep -qF -- "$1" "$T/output"; then pass "it said: $1"; else fail "it did not say: $1"; fi
}
answering() { # <commit expected from /status, or "nothing">
	local commit
	commit=$(curl -fs --max-time 5 "http://localhost:$PORT/query/v1/status" 2> /dev/null | sed -n 's/.*"commit":"\([^"]*\)".*/\1/p') || true
	if [ "${commit:-nothing}" = "$1" ]; then pass "/status answers with commit ${1:0:7}"; else fail "/status answers with commit ${commit:-nothing}, expected $1"; fi
}
link() { # <link> <expected file name in releases/, or "nothing">
	local target
	target=$(basename "$(readlink "$APP/$1" 2> /dev/null || echo nothing)")
	if [ "$target" = "$2" ]; then pass "$1 -> $2"; else fail "$1 -> $target, expected $2"; fi
}
releases() { # <expected file names, sorted, separated by spaces>
	local found
	found=$(cd "$APP/releases" 2> /dev/null && ls -A | sort | tr '\n' ' ' | sed 's/ $//') || true
	if [ "$found" = "$1" ]; then pass "releases/ holds: $1"; else fail "releases/ holds: $found, expected: $1"; fi
}

JAR_A=NDExQuery-9.9.9-aaaaaaa.jar
JAR_B=NDExQuery-9.9.9-bbbbbbb.jar
JAR_D=NDExQuery-9.9.9-ddddddd.jar
JAR_E=NDExQuery-9.9.9-eeeeeee.jar

build a "$A" develop "$REAL_JAR"
build b "$B" develop "$REAL_JAR"
build broken "$C" develop
build d "$D" master "$REAL_JAR"
build e "$E" develop "$REAL_JAR"
build local unknown unknown "$REAL_JAR"

step "A branch this server does not accept is refused"
write_conf "master"
publish a develop
deploy 1 develop
says "does not accept builds of 'develop'"
answering nothing
releases ""
write_conf "develop master"

step "A branch nothing was published for"
deploy 1 master
says "Could not download"
releases ""

step "The first deploy"
deploy 0 develop
answering "$A"
link current.jar $JAR_A
link previous.jar nothing

step "Deploying the build that is running changes nothing"
deploy 0 develop
says "already running"
answering "$A"

step "The next build"
publish b develop
deploy 0 develop
answering "$B"
link current.jar $JAR_B
link previous.jar $JAR_A

step "A jar that does not match its checksum is not installed"
publish e develop
echo "0000000000000000000000000000000000000000000000000000000000000000  NDExQuery.jar" > "$PUBLISHED/build-develop/NDExQuery.jar.sha256"
deploy 1 develop
says "checksum"
answering "$B"
link current.jar $JAR_B

step "A jar that was not built by CI is not installed"
publish local develop
deploy 1 develop
says "not built by CI"
answering "$B"

step "A jar built from another branch is not installed"
publish d develop
deploy 1 develop
says "was built from 'master', not from 'develop'"
answering "$B"
link current.jar $JAR_B

step "A build that does not start is replaced by the one that ran before"
publish broken develop
deploy 1 develop
says "$JAR_B is running again"
answering "$B"
link current.jar $JAR_B
link previous.jar $JAR_A
releases "$JAR_A $JAR_B"

step "Rollback, and rollback again to undo it"
deploy 0 --rollback
answering "$A"
link current.jar $JAR_A
link previous.jar $JAR_B
deploy 0 --rollback
answering "$B"
link current.jar $JAR_B
link previous.jar $JAR_A

step "A build of master, and the oldest jar is deleted"
publish d master
deploy 0 master
answering "$D"
link current.jar $JAR_D
link previous.jar $JAR_B
releases "$JAR_B $JAR_D"

step "A process outside the service that holds the port is not mistaken for the new build"
"$T/systemctl" stop
(cd "$APP" && exec "$JAVA_HOME/bin/java" -Dndex.queryport="$PORT" -jar "$APP/releases/$JAR_B" > /dev/null 2>&1) &
STRAY=$!
for _ in $(seq 1 40); do curl -fs "http://localhost:$PORT/query/v1/status" > /dev/null 2>&1 && break; sleep 0.5; done
answering "$B"
publish e develop
deploy 2 develop
says "probably DOWN"
says "Stop that process, then deploy again."
kill "$STRAY" 2> /dev/null || true
wait "$STRAY" 2> /dev/null || true

step "After that the same deploy works"
deploy 0 develop
answering "$E"
link current.jar $JAR_E

step "The status"
deploy 0 --status
says "Installed: $JAR_E"
says "Service:   active"
says "\"commit\":\"$E\""

step "What deploy.log recorded"
sed 's/^/    | /' "$APP/deploy.log"

echo
if [ "$FAILURES" -gt 0 ]; then
	echo "$FAILURES check(s) FAILED"
	exit 1
fi
echo "All checks passed"
