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
F=$(printf 'f%.0s' {1..40})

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
	local tries=0
	if running; then
		kill "\$(cat "\$pidfile")"
		# Like systemd: ask first, and kill what does not go.
		while running; do
			tries=\$((tries + 1))
			if [ "\$tries" -eq 50 ]; then kill -9 "\$(cat "\$pidfile")"; fi
			sleep 0.1
		done
	fi
	rm -f "\$pidfile"
}
start() {
	local clean=
	# systemd starts a service with the signals at their defaults. A process started from
	# here would inherit the ones that deploy.sh ignores while it puts a build back, and
	# a JVM that ignores SIGTERM cannot be stopped.
	if env --default-signal=TERM true 2> /dev/null; then clean="env --default-signal=TERM,INT"; fi
	cd "$APP" && mkdir -p logs
	nohup \$clean "$JAVA_HOME/bin/java" -Dndex.queryport=$PORT -jar "$APP/current.jar" >> "$APP/console.out" 2>&1 &
	echo \$! > "\$pidfile"
}
case \$1 in
	restart)
		stop
		# A restart that fails once, when a test asks for it.
		if [ -e "$T/fail-next-restart" ]; then rm -f "$T/fail-next-restart"; echo "systemctl stand-in: the restart failed" >&2; exit 1; fi
		start
		;;
	stop) stop ;;
	is-active)
		if running; then state=active; else state=inactive; fi
		[ "\$2" = --quiet ] || echo \$state
		[ \$state = active ] || exit 3
		;;
	show)
		case \$3 in
			LoadState) echo LoadState=loaded ;;
			MainPID) if running; then echo "MainPID=\$(cat "\$pidfile")"; else echo MainPID=0; fi ;;
		esac
		;;
	status) if running; then echo "running, pid \$(cat "\$pidfile")"; else echo "not running"; tail -n 3 "$APP/console.out" 2> /dev/null; fi ;;
	*) echo "systemctl stand-in: unexpected \$*" >&2; exit 1 ;;
esac
SHIM
chmod +x "$T/systemctl"

# deploy.sh runs with this mv in front of the real one. It is mv, except for what a
# test asked for by writing one of two files:
#   fail-mv-to   a path. The move to it fails, once.
#   after-mv     three lines: a signal, a link, and the start of a jar name. Once that link
#                has been pointed at such a jar, deploy.sh is sent the signal, once.
REAL_MV=$(command -v mv)
mkdir -p "$T/bin"
cat > "$T/bin/mv" <<SHIM
#!/bin/bash
dst=\${!#}
src=\${@:\$#-1:1}
if [ -e "$T/fail-mv-to" ] && [ "\$dst" = "\$(cat "$T/fail-mv-to")" ]; then
	rm -f "$T/fail-mv-to"
	echo "mv stand-in: cannot move to \$dst" >&2
	exit 1
fi
if [ -e "$T/after-mv" ]; then
	{ read -r signal; read -r link; read -r jar; } < "$T/after-mv"
	if [ "\$dst" = "\$link" ] && [[ "\$(readlink "\$src")" == "releases/\$jar"* ]]; then
		rm -f "$T/after-mv"
		"$REAL_MV" "\$@"
		code=\$?
		kill "-\$signal" "\$PPID"
		exit \$code
	fi
fi
exec "$REAL_MV" "\$@"
SHIM
chmod +x "$T/bin/mv"

# The jar tool deploy.sh uses. It is the one of the JDK, until a test makes it fail.
mkdir -p "$T/jdk/bin"
cat > "$T/jdk/bin/jar" <<SHIM
#!/bin/bash
if [ -e "$T/fail-jar" ]; then
	echo "jar stand-in: cannot run" >&2
	exit 1
fi
exec "$JAVA_HOME/bin/jar" "\$@"
SHIM
chmod +x "$T/jdk/bin/jar"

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
JAVA_HOME=$T/jdk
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
	PATH="$T/bin:$PATH" "$APP/deploy.sh" "$2" > "$T/output" 2>&1 || code=$?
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
answering_branch() { # <branch expected from /status>
	local branch
	branch=$(curl -fs --max-time 5 "http://localhost:$PORT/query/v1/status" 2> /dev/null | sed -n 's/.*"branch":"\([^"]*\)".*/\1/p') || true
	if [ "$branch" = "$1" ]; then pass "/status answers with branch $1"; else fail "/status answers with branch ${branch:-nothing}, expected $1"; fi
}
reported_pid() {
	curl -fs --max-time 5 "http://localhost:$PORT/query/v1/status" 2> /dev/null | sed -n 's/.*"pid":"\([^"]*\)".*/\1/p' || true
}
recorded() { # <text expected in the last line of deploy.log>
	local last
	last=$(tail -n 1 "$APP/deploy.log")
	case $last in
		*"$1"*) pass "deploy.log ends with: $1" ;;
		*) fail "deploy.log ends with: $last, expected: $1" ;;
	esac
}
# Starts a jar the way somebody would by hand, outside the service, and waits for it to answer.
start_by_hand() { # <jar>
	(cd "$APP" && mkdir -p logs && exec "$JAVA_HOME/bin/java" -Dndex.queryport="$PORT" -jar "$1" > /dev/null 2>&1) &
	STRAY=$!
	for _ in $(seq 1 40); do curl -fs "http://localhost:$PORT/query/v1/status" > /dev/null 2>&1 && break; sleep 0.5; done
}
stop_by_hand() {
	kill "$STRAY" 2> /dev/null || true
	wait "$STRAY" 2> /dev/null || true
}
# Starts a deploy and sends it a signal while it waits for the restarted service.
deploy_interrupted() { # <signal> <expected exit code> <argument>
	local pid code=0
	PATH="$T/bin:$PATH" "$APP/deploy.sh" "$3" > "$T/output" 2>&1 &
	pid=$!
	for _ in $(seq 1 60); do grep -q "^Restarting" "$T/output" && break; sleep 0.5; done
	sleep 3
	kill "-$1" "$pid"
	wait "$pid" 2> /dev/null || code=$?
	sed 's/^/    | /' "$T/output"
	if [ "$code" -eq "$2" ]; then pass "deploy.sh $3, sent $1, ended with $code"; else fail "deploy.sh $3, sent $1, ended with $code, expected $2"; fi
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

build a "$A" develop "$REAL_JAR"
build b "$B" develop "$REAL_JAR"
build broken "$C" develop
build d "$D" master "$REAL_JAR"
build e "$E" develop "$REAL_JAR"
build e_master "$E" master "$REAL_JAR"
build f "$F" develop "$REAL_JAR"
build local unknown unknown "$REAL_JAR"
# The same build as f, made again, and this time it does not start.
build f_again "$F" develop

# The name deploy.sh gives a build in releases/: version, branch, commit and checksum.
name_of() { # <build> <branch> <commit>
	printf 'NDExQuery-9.9.9-%s-%s-%s.jar\n' "$2" "${3:0:7}" "$(sha256sum "$BUILDS/$1.jar" | cut -c1-8)"
}
JAR_A=$(name_of a develop "$A")
JAR_B=$(name_of b develop "$B")
JAR_C=$(name_of broken develop "$C")
JAR_D=$(name_of d master "$D")
JAR_E=$(name_of e develop "$E")
JAR_E_MASTER=$(name_of e_master master "$E")
JAR_F=$(name_of f develop "$F")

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

step "The build that is asked for runs, but somebody started it by hand: that is not a deploy"
publish a develop
start_by_hand "$BUILDS/a.jar"
answering "$A"
deploy 2 develop
says "Stop that process, then deploy again."
stop_by_hand
answering nothing

step "The first deploy"
deploy 0 develop
answering "$A"
link current.jar "$JAR_A"
link previous.jar nothing

step "Deploying the build that is running changes nothing"
deploy 0 develop
says "already running"
answering "$A"

step "The next build"
publish b develop
deploy 0 develop
answering "$B"
link current.jar "$JAR_B"
link previous.jar "$JAR_A"

step "A jar that does not match its checksum is not installed"
publish e develop
echo "0000000000000000000000000000000000000000000000000000000000000000  NDExQuery.jar" > "$PUBLISHED/build-develop/NDExQuery.jar.sha256"
deploy 1 develop
says "checksum"
answering "$B"
link current.jar "$JAR_B"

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
link current.jar "$JAR_B"

step "A build that does not start is replaced by the one that ran before"
publish broken develop
deploy 1 develop
says "$JAR_B is running again"
answering "$B"
link current.jar "$JAR_B"
link previous.jar "$JAR_A"
releases "$JAR_A $JAR_B"

step "Rollback, and rollback again to undo it"
deploy 0 --rollback
answering "$A"
link current.jar "$JAR_A"
link previous.jar "$JAR_B"
deploy 0 --rollback
answering "$B"
link current.jar "$JAR_B"
link previous.jar "$JAR_A"

step "A build of master, and the oldest jar is deleted"
publish d master
deploy 0 master
answering "$D"
link current.jar "$JAR_D"
link previous.jar "$JAR_B"
releases "$JAR_B $JAR_D"

step "A process outside the service that holds the port is not mistaken for the new build"
"$T/systemctl" stop
start_by_hand "$APP/releases/$JAR_B"
answering "$B"
publish e develop
deploy 2 develop
says "probably DOWN"
says "Stop that process, then deploy again."
stop_by_hand

step "After that the same deploy works"
deploy 0 develop
answering "$E"
link current.jar "$JAR_E"

step "develop and master at the same commit are two builds"
publish e_master master
deploy 0 master
answering "$E"
answering_branch master
link current.jar "$JAR_E_MASTER"
link previous.jar "$JAR_E"
deploy 0 develop
answering_branch develop
link current.jar "$JAR_E"
link previous.jar "$JAR_E_MASTER"

step "A deploy of the previous build that fails leaves that build where it was"
publish f develop
deploy 0 develop
answering "$F"
deploy 0 --rollback
answering "$E"
link current.jar "$JAR_E"
link previous.jar "$JAR_F"
touch "$T/fail-next-restart"
deploy 1 develop
says "$JAR_E is running again"
answering "$E"
link current.jar "$JAR_E"
link previous.jar "$JAR_F"
releases "$JAR_E $JAR_F"
deploy 0 --rollback
answering "$F"
link current.jar "$JAR_F"
link previous.jar "$JAR_E"

step "A deploy that loses its connection puts back the build that ran"
publish broken develop
deploy_interrupted HUP 129 develop
answering "$F"
link current.jar "$JAR_F"
link previous.jar "$JAR_E"
releases "$JAR_E $JAR_F"
recorded "INTERRUPTED"

step "A deploy that is killed outright is undone by the next run"
deploy_interrupted KILL 137 develop
answering nothing
link current.jar "$JAR_C"
link previous.jar "$JAR_F"
deploy 0 --status
says "was cut off while switching to $JAR_C"
deploy 0 --rollback
says "has been undone"
answering "$F"
link current.jar "$JAR_F"
link previous.jar "$JAR_E"
releases "$JAR_E $JAR_F"
recorded "CUT OFF"
if [ -e "$APP/.switch" ]; then fail "the note of the switch is still there"; else pass "the note of the switch is gone"; fi
publish f develop

step "A link that cannot be changed stops the deploy before anything is restarted"
link current.jar "$JAR_F"
link previous.jar "$JAR_E"
PID_BEFORE=$(reported_pid)
publish e develop
echo "$APP/previous.jar" > "$T/fail-mv-to"
deploy 1 develop
says "Nothing was changed"
link current.jar "$JAR_F"
link previous.jar "$JAR_E"
answering "$F"
if [ "$(reported_pid)" = "$PID_BEFORE" ]; then pass "the service was not restarted"; else fail "the service was restarted"; fi
deploy 0 develop
answering "$E"
link current.jar "$JAR_E"
link previous.jar "$JAR_F"

step "A signal while the previous build is being put back does not stop that"
publish broken develop
printf '%s\n' HUP "$APP/current.jar" "NDExQuery-9.9.9-develop-${E:0:7}" > "$T/after-mv"
deploy 1 develop
if [ -e "$T/after-mv" ]; then fail "the signal was not sent"; else pass "the signal was sent right after current.jar went back"; fi
says "$JAR_E is running again"
answering "$E"
link current.jar "$JAR_E"
link previous.jar "$JAR_F"

step "A build that is made again does not take the place of the jar that is here"
publish f_again develop
deploy 1 develop
says "$JAR_E is running again"
link previous.jar "$JAR_F"
deploy 0 --rollback
answering "$F"
link current.jar "$JAR_F"
link previous.jar "$JAR_E"

step "A rollback follows the branches the server accepts"
publish d master
deploy 0 master
answering "$D"
link previous.jar "$JAR_F"
write_conf "master"
deploy 1 develop
says "does not accept builds of 'develop'"
deploy 1 --rollback
says "which this server does not accept"
answering "$D"
link current.jar "$JAR_D"
write_conf "develop master"
deploy 0 --rollback
answering "$F"
link current.jar "$JAR_F"
link previous.jar "$JAR_D"

step "A jar that cannot be looked into is not taken for a jar that says nothing"
deploy 0 --rollback
answering "$D"
link previous.jar "$JAR_F"
write_conf "master"
touch "$T/fail-jar"
deploy 1 --rollback
says "cannot be read"
answering "$D"
link current.jar "$JAR_D"
deploy 1 master
says "cannot be read"
rm -f "$T/fail-jar"
write_conf "develop master"

step "A signal between the two links leaves both as they were"
PID_BEFORE=$(reported_pid)
publish e develop
printf '%s\n' HUP "$APP/previous.jar" "NDExQuery-" > "$T/after-mv"
deploy 129 develop
if [ -e "$T/after-mv" ]; then fail "the signal was not sent"; else pass "the signal was sent right after previous.jar was changed"; fi
link current.jar "$JAR_D"
link previous.jar "$JAR_F"
answering "$D"
if [ "$(reported_pid)" = "$PID_BEFORE" ]; then pass "the service was not restarted"; else fail "the service was restarted"; fi
deploy 0 --rollback
answering "$F"
link current.jar "$JAR_F"
link previous.jar "$JAR_D"

step "A deploy that is killed between the two links is undone by the next run"
PID_BEFORE=$(reported_pid)
printf '%s\n' KILL "$APP/previous.jar" "NDExQuery-" > "$T/after-mv"
deploy 137 develop
link current.jar "$JAR_F"
link previous.jar "$JAR_F"
deploy 0 --rollback
says "has been undone"
link current.jar "$JAR_F"
link previous.jar "$JAR_D"
answering "$F"
if [ "$(reported_pid)" = "$PID_BEFORE" ]; then pass "the service was not restarted"; else fail "the service was restarted"; fi

step "The jar that is installed has gone: a deploy of that build puts it back"
publish f develop
mv "$APP/releases/$JAR_F" "$T/gone.jar"
deploy 0 develop
if grep -q "already running" "$T/output"; then fail "it said the build is already running"; else pass "it did not say the build is already running"; fi
if [ -f "$APP/releases/$JAR_F" ]; then pass "the jar is there again"; else fail "current.jar points at nothing"; fi
answering "$F"
link current.jar "$JAR_F"
link previous.jar "$JAR_D"

step "A switch that was cut off after its build came up needs nothing more"
printf '%s\n' "$JAR_F" "$JAR_D" "" "" > "$APP/.switch"
deploy 0 develop
says "so that switch had got far enough"
says "already running"
if [ -e "$APP/.switch" ]; then fail "the note of the switch is still there"; else pass "the note of the switch is gone"; fi
link current.jar "$JAR_F"
link previous.jar "$JAR_D"

step "A switch that was cut off and cannot be undone stops the next deploy"
publish broken develop
deploy_interrupted KILL 137 develop
link current.jar "$JAR_C"
link previous.jar "$JAR_F"
publish e develop
echo "$APP/current.jar" > "$T/fail-mv-to"
deploy 2 develop
says "could not be undone"
if [ -e "$APP/.switch" ]; then pass "the note of the switch is still there"; else fail "the note of the switch is gone"; fi
if [ -f "$APP/releases/$JAR_F" ]; then pass "the last build that worked is still there"; else fail "the last build that worked was deleted"; fi
link current.jar "$JAR_C"
link previous.jar "$JAR_F"
if grep -q "^Deployed" "$T/output"; then fail "it deployed all the same"; else pass "nothing was deployed"; fi

step "The run after that undoes the switch, and then deploys"
deploy 0 develop
says "Going back to $JAR_F"
answering "$E"
link current.jar "$JAR_E"
link previous.jar "$JAR_F"
if [ -e "$APP/.switch" ]; then fail "the note of the switch is still there"; else pass "the note of the switch is gone"; fi
deploy 0 --rollback
answering "$F"
link current.jar "$JAR_F"
link previous.jar "$JAR_E"

step "A switch that was cut off is undone, but the build that ran does not start: the deploy goes on from the right links"
publish broken develop
deploy_interrupted KILL 137 develop
publish e develop
touch "$T/fail-next-restart"
deploy 0 develop
says "Going back to $JAR_F failed too"
answering "$E"
link current.jar "$JAR_E"
link previous.jar "$JAR_F"
if [ -e "$APP/.switch" ]; then fail "the note of the switch is still there"; else pass "the note of the switch is gone"; fi
deploy 0 --rollback
answering "$F"
link current.jar "$JAR_F"
link previous.jar "$JAR_E"

step "The status"
deploy 0 --status
says "Installed: $JAR_F"
says "Service:   active"
says "\"commit\":\"$F\""

step "What deploy.log recorded"
sed 's/^/    | /' "$APP/deploy.log"

echo
if [ "$FAILURES" -gt 0 ]; then
	echo "$FAILURES check(s) FAILED"
	exit 1
fi
echo "All checks passed"
