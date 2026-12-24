#!/bin/bash
#
# Installs a build of the NDEx query service on this server and restarts it.
#
#   deploy.sh <branch>     Install the latest build that CI published for a branch.
#   deploy.sh --rollback   Go back to the build that ran before the last deploy.
#   deploy.sh --status     Show what is installed and what is running.
#
# A build is installed only if its checksum is right and it says that CI built
# it from <branch>. After the restart the script waits until the process that
# systemd started reports that build on /status. If it does not, or if the
# script is interrupted before it has seen that, the build that ran before is
# put back. A script that is killed cannot do that, so it leaves a note of what
# it was doing, and the next run of the script does it.
#
# This file lives in the directory the service runs from, next to deploy.conf,
# which holds the settings of this server. Nothing about a particular server is
# in this file. deploy/README.md in the repository describes the one-time setup.

set -euo pipefail

APP_DIR=$(cd "$(dirname "$(readlink -f "${BASH_SOURCE[0]}")")" && pwd)

# ---------------------------------------------------------------- settings
# These are the defaults. deploy.conf overrides them.

# Branches this server accepts builds of, separated by spaces. Required.
ALLOWED_BRANCHES=
# The user that owns the files and runs the service. When somebody else runs this
# script it switches to that user with sudo. Empty: run as whoever calls it.
RUN_AS=
REPO=ndexbio/ndex-neighborhood-query-java
# Where the builds are. Build <branch> is at $DOWNLOAD_BASE/build-<branch>/.
DOWNLOAD_BASE=
SERVICE=ndex-query.service
SYSTEMCTL=/usr/bin/systemctl
# How RUN_AS gets the right to restart the service. See deploy/ndex-query.sudoers.example.
SUDO="sudo -n"
PORT=8284
# A JDK. Its jar tool reads the build properties of a jar. Empty: the jar on the PATH.
JAVA_HOME=
# How many jars to keep in releases/.
KEEP=5
# Seconds to wait for a restarted service to answer.
START_TIMEOUT=30

CONF=$APP_DIR/deploy.conf
[ -f "$CONF" ] || { echo "ERROR: $CONF is missing. See deploy/README.md in the repository." >&2; exit 1; }
# shellcheck source=/dev/null
. "$CONF"
: "${DOWNLOAD_BASE:=https://github.com/$REPO/releases/download}"

if [ -n "$JAVA_HOME" ]; then
	JAR_TOOL=$JAVA_HOME/bin/jar
else
	JAR_TOOL=$(command -v jar || true)
fi

JAR=NDExQuery.jar
BUILD_PROPERTIES=org/ndexbio/build.properties
RELEASES=$APP_DIR/releases
# The note of a switch from one build to another. It is written before a link changes
# and deleted when the switch is over. A run that finds it knows that the run before it
# was killed in the middle of a switch, and what the links pointed at before.
JOURNAL=$APP_DIR/.switch

# ---------------------------------------------------------------- helpers

# Output must not end the script: after a lost connection there is nobody to write to,
# and the build that ran before still has to be put back.
log() { printf '%s\n' "$*" 2> /dev/null || true; }

die() {
	printf 'ERROR: %s\n' "$*" >&2 || true
	exit 1
}

# Adds a line to deploy.log: when, who, what. A log that cannot be written does not
# stop a deploy.
record() {
	printf '%s %s %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "${SUDO_USER:-$(id -un)}" "$*" >> "$APP_DIR/deploy.log" \
		|| log "WARNING: $APP_DIR/deploy.log could not be written."
}

usage() {
	sed -n '3,7p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
	log ""
	log "Branches this server accepts: ${ALLOWED_BRANCHES:-none, set ALLOWED_BRANCHES in $CONF}"
}

# What answers on /status, or nothing if nothing does.
status_json() {
	curl --fail --silent --max-time 5 "http://localhost:$PORT/query/v1/status" 2> /dev/null || true
}

# A value from an answer of /status.
status_field() { # <answer> <name>
	printf '%s\n' "$1" | sed -n 's/.*"'"$2"'"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p'
}

# The process id of the service according to systemd, or nothing when it is not running.
service_pid() {
	local pid
	pid=$("$SYSTEMCTL" show -p MainPID "$SERVICE" 2> /dev/null | sed -n 's/^MainPID=//p')
	if [ -n "$pid" ] && [ "$pid" != 0 ]; then
		printf '%s\n' "$pid"
	fi
}

# Whether an answer of /status comes from the process that systemd started. A jar that
# somebody started by hand can hold the port and answer in place of the service. An
# answer without a process id is from a jar that is too old to tell, and is accepted
# when the service is running.
from_service() { # <answer>
	local pid reported
	pid=$(service_pid)
	reported=$(status_field "$1" pid)
	[ -n "$1" ] && [ -n "$pid" ] && { [ -z "$reported" ] || [ "$reported" = "$pid" ]; }
}

# The build the service runs, as "<commit> <branch> <build time>". Nothing when the
# service is not running or when it is not the service that answers.
service_build() {
	local answer
	answer=$(status_json)
	if from_service "$answer" && [ -n "$(status_field "$answer" pid)" ]; then
		printf '%s %s %s\n' "$(status_field "$answer" commit)" "$(status_field "$answer" branch)" "$(status_field "$answer" buildTime)"
	fi
}

# Whether this server takes builds of a branch.
accepts() { # <branch>
	local candidate
	for candidate in $ALLOWED_BRANCHES; do
		if [ "$candidate" = "$1" ]; then return 0; fi
	done
	return 1
}

is_commit() { [[ $1 =~ ^[0-9a-f]{40}$ ]]; }

sha256_of() { # <file>
	sha256sum "$1" | sed 's/[[:space:]].*//'
}

# Unpacks the build properties of a jar, once in a run, and prints the directory they
# are in. For a jar without them, which is a jar from before the service reported its
# build, the directory has no such file.
#
# Fails when the jar cannot be read. That is not the same as a jar without properties,
# and nothing may take the one for the other: a jar that could not be looked into has
# not said that it is old, or which branch it is from.
inspect() { # <path of the jar>
	local key dir
	key=$(printf '%s' "$1" | sha256sum | cut -c1-16) || return 1
	dir=$WORK/inspected/$key
	if [ ! -e "$dir/.read" ]; then
		mkdir -p "$dir" || return 1
		(cd "$dir" && "$JAR_TOOL" xf "$1" "$BUILD_PROPERTIES") > /dev/null 2>&1 || return 1
		: > "$dir/.read" || return 1
	fi
	printf '%s\n' "$dir"
}

# Prints a value from the build properties of a jar, or nothing if the jar has none.
# Fails when the jar cannot be read.
jar_property() { # <path of the jar> <key>
	local dir
	dir=$(inspect "$1") || return 1
	if [ -f "$dir/$BUILD_PROPERTIES" ]; then
		sed -n "s/^$2=//p" "$dir/$BUILD_PROPERTIES" | tr -d '\r' | sed -n '1p'
	fi
}

# The build a jar must report once it runs, as "<commit> <branch> <build time>". The
# time tells two jars of one commit apart, which is what CI makes when a run is started
# again. Nothing for a jar from before the service reported its build.
# Fails when the jar cannot be read.
build_of() { # <path of the jar>
	local commit branch time
	commit=$(jar_property "$1" commit) || return 1
	if is_commit "$commit"; then
		branch=$(jar_property "$1" branch) || return 1
		time=$(jar_property "$1" time) || return 1
		printf '%s %s %s\n' "$commit" "$branch" "$time"
	fi
}

# The file name in releases/ that a link points at, or nothing.
link_target() { # <link name>
	local target
	if target=$(readlink "$APP_DIR/$1" 2> /dev/null); then
		basename "$target"
	fi
}

# Points a link at a jar in releases/. The link is replaced in one step, so there is
# never a moment without a jar behind it.
#
# The callers check what this returns. "set -e" does not do it for them: bash turns it
# off inside every function that is called as a condition, as switch_to is.
point() { # <link name> <file name in releases/>
	ln -sfn "releases/$2" "$APP_DIR/$1.new" && mv -T "$APP_DIR/$1.new" "$APP_DIR/$1"
}

# How many checks in a row the same process of the service must be there before a jar
# that cannot say which process answers is taken to be running.
STEADY_CHECKS=4

# Restarts the service and waits until the process systemd started reports the build
# given.
#
# A jar from before the service reported its build is waited for without a build. It
# cannot say which process answers, so it counts when the same process of the service
# is there on $STEADY_CHECKS checks in a row while something answers. A service that
# cannot get the port, because another process holds it, ends long before that.
restart_and_wait() { # [<build>]
	local want=${1:-} deadline pid seen="" steady=0
	# show_failure compares the log of the service with the time of this file.
	touch "$WORK/restarted"
	# 9>&- keeps the lock of this deploy from being inherited by whatever gets started.
	# shellcheck disable=SC2086
	$SUDO "$SYSTEMCTL" restart "$SERVICE" 9>&- || return 1
	deadline=$(($(date +%s) + START_TIMEOUT))
	while [ "$(date +%s)" -lt "$deadline" ]; do
		sleep 1
		if [ -n "$want" ]; then
			if [ "$(service_build)" = "$want" ]; then return 0; fi
			continue
		fi
		pid=$(service_pid)
		if [ -n "$pid" ] && [ "$pid" = "$seen" ] && from_service "$(status_json)"; then
			steady=$((steady + 1))
			if [ "$steady" -ge $((STEADY_CHECKS - 1)) ]; then return 0; fi
		else
			seen=$pid
			steady=0
		fi
	done
	return 1
}

# Shows why the service did not start.
show_failure() {
	local latest answer
	log "--- $SERVICE"
	"$SYSTEMCTL" status "$SERVICE" --no-pager --lines=15 2>&1 | sed 's/^/    /' || true
	latest=$(find "$APP_DIR/logs" -maxdepth 1 -type f -printf '%T@ %p\n' 2> /dev/null | sort -rn | sed -n '1s/^[^ ]* //p')
	if [ -n "$latest" ] && [ "$latest" -nt "$WORK/restarted" ]; then
		log "--- last lines of $latest"
		tail -n 15 "$latest" | sed 's/^/    /' || true
	else
		log "--- The service wrote nothing to its log since the restart."
		log "    sudo journalctl -u $SERVICE -n 30   shows what it printed instead."
	fi
	log "---"
	answer=$(status_json)
	if [ -n "$answer" ] && ! from_service "$answer"; then
		log "Port $PORT is answered by a process that $SERVICE did not start: $answer"
		log "Stop that process, then deploy again."
	fi
}

# Deletes the oldest jars in releases/, keeping the newest $KEEP and the ones in use.
prune() {
	local current previous count=0 name
	current=$(link_target current.jar)
	previous=$(link_target previous.jar)
	# Without knowing which jar runs, nothing is deleted. Nor while there is a note of a
	# switch: it may name a jar that no link points at now.
	if [ -z "$current" ] || [ -e "$JOURNAL" ]; then
		return 0
	fi
	while IFS= read -r name; do
		count=$((count + 1))
		if [ "$count" -le "$KEEP" ] || [ "$name" = "$current" ] || [ "$name" = "$previous" ]; then
			continue
		fi
		log "Deleting the old build $name"
		rm -f -- "${RELEASES:?}/${name:?}"
	done < <(find "$RELEASES" -maxdepth 1 -type f -name '*.jar' -printf '%T@ %f\n' | sort -rn | sed 's/^[^ ]* //')
}

# ---------------------------------------------------------------- switching builds

# The switch that is under way. SWITCHING is the jar that is being switched to and that
# has not been seen running yet. It is empty when no switch is under way. The next
# three are what the links pointed at before, and the build of the jar that ran.
# on_exit undoes a switch that is under way when the script ends, whatever ends it.
SWITCHING=
BEFORE_CURRENT=
BEFORE_PREVIOUS=
BEFORE_BUILD=
# The jar that this run added to releases/, if it added one.
ADDED=
# What became of a switch that an earlier run left unfinished: finished, undone or failed.
RESUMED=
# Set when this run has done what it was asked to do.
DONE=

# While a build is being put back, nothing interrupts the script.
shield() { trap '' HUP INT TERM; }

# A signal ends the script through on_exit.
unshield() {
	trap 'exit 129' HUP
	trap 'exit 130' INT
	trap 'exit 143' TERM
}

# Writes the note of the switch that is about to start, in one step: the jar to switch
# to, what the two links point at, and the jar this run added.
write_journal() { # <file name in releases/>
	printf '%s\n' "$1" "$BEFORE_CURRENT" "$BEFORE_PREVIOUS" "$ADDED" > "$JOURNAL.new" && mv -T "$JOURNAL.new" "$JOURNAL"
}

clear_journal() {
	rm -f -- "${JOURNAL:?}"
}

# Points the two links at what they pointed at before the switch. A link that is right
# already is left alone. Fails when a link could not be changed.
#
# current.jar goes first, and previous.jar is only touched once that worked. Until then
# previous.jar points at the build that ran, and must go on doing so: it is what keeps
# that jar from being deleted and what a rollback goes to.
restore_links() {
	if [ -n "$BEFORE_CURRENT" ] && [ "$(link_target current.jar)" != "$BEFORE_CURRENT" ]; then
		point current.jar "$BEFORE_CURRENT" || return 1
	fi
	if [ -n "$BEFORE_PREVIOUS" ]; then
		if [ "$(link_target previous.jar)" != "$BEFORE_PREVIOUS" ]; then
			point previous.jar "$BEFORE_PREVIOUS" || return 1
		fi
	elif [ -L "$APP_DIR/previous.jar" ]; then
		rm -f -- "${APP_DIR:?}/previous.jar" || return 1
	fi
}

# Deletes the jar that this run added to releases/, unless a link points at it. A jar
# that was here before is never deleted for a deploy that failed.
discard_added() {
	if [ -n "$ADDED" ] && [ "$(link_target current.jar)" != "$ADDED" ] && [ "$(link_target previous.jar)" != "$ADDED" ]; then
		rm -f -- "${RELEASES:?}/${ADDED:?}"
	fi
}

# Makes a jar in releases/ the build to run, restarts the service and waits for the
# build.
#
# Before a link changes, the switch is noted, in this script and in the note that
# outlives it. previous.jar is set before current.jar, so --rollback knows what ran
# before from the moment current.jar changes.
#
# Returns 0 when the build runs.
# Returns 1 when it did not come up. The switch is still under way then, and
#   undo_switch puts back what ran before.
# Returns 3 when the note or a link could not be written. The service was not
#   restarted, and the links are as they were unless the note is still there.
# Returns 4 when a jar could not be read. Nothing was changed.
switch_to() { # <file name in releases/>
	local name=$1 want
	BEFORE_CURRENT=$(link_target current.jar)
	BEFORE_PREVIOUS=$(link_target previous.jar)
	BEFORE_BUILD=
	# Both jars are looked into now. Putting a build back must not depend on being able to.
	want=$(build_of "$RELEASES/$name") || return 4
	if [ -n "$BEFORE_CURRENT" ] && [ -f "$RELEASES/$BEFORE_CURRENT" ]; then
		BEFORE_BUILD=$(build_of "$RELEASES/$BEFORE_CURRENT") || return 4
	fi

	SWITCHING=$name
	if ! write_journal "$name"; then
		SWITCHING=
		return 3
	fi
	if [ -n "$BEFORE_CURRENT" ] && [ "$BEFORE_CURRENT" != "$name" ] && [ -f "$RELEASES/$BEFORE_CURRENT" ]; then
		if ! point previous.jar "$BEFORE_CURRENT"; then
			abandon_switch
			return 3
		fi
	fi
	if ! point current.jar "$name"; then
		abandon_switch
		return 3
	fi

	log "Restarting $SERVICE"
	if restart_and_wait "$want"; then
		SWITCHING=
		clear_journal
		return 0
	fi
	return 1
}

# Gives up a switch before the service was restarted, because a link could not be
# changed: the links go back. If they cannot, the note stays for the next run.
abandon_switch() {
	SWITCHING=
	if restore_links; then
		clear_journal
	fi
}

# Undoes the switch that is under way: the links go back to what they were, and the
# service is restarted unless it never left the build that ran before. <what> says what
# happened, for deploy.log.
# Returns 0 when the build that ran before runs, 2 when it does not.
undo_switch() { # <what>
	# From here on nothing interrupts the script. A deploy that was cut short relies on
	# this, and so does one that failed: a signal that arrives now would otherwise end
	# the script between the links and the restart, with the service down.
	shield
	local what=$1 name=$SWITCHING back=$BEFORE_CURRENT previous
	SWITCHING=
	if [ -z "$back" ] || [ "$back" = "$name" ] || [ ! -f "$RELEASES/$back" ]; then
		clear_journal
		record "$what, and there was no other build to go back to"
		log "There is no other build to go back to."
		previous=$(link_target previous.jar)
		if [ -n "$previous" ] && [ "$previous" != "$name" ] && [ -f "$RELEASES/$previous" ]; then
			log "$0 --rollback goes back to $previous."
		fi
		return 2
	fi
	log "Going back to $back"
	if ! restore_links; then
		# The note stays. It is the only record of what the links should point at, and
		# while it is there no run does anything but try this again.
		record "$what, and the links could not be put back"
		log "The links could not be put back: current.jar -> $(link_target current.jar), previous.jar -> $(link_target previous.jar)."
		log "The next run of this script tries again, and does nothing else until that works."
		return 2
	fi
	if [ -n "$BEFORE_BUILD" ] && [ "$(service_build)" = "$BEFORE_BUILD" ]; then
		# The switch ended before the restart, so the service never left that build.
		clear_journal
		discard_added
		record "$what before the service was restarted, $back went on running"
		log "$back is still running. The service was not restarted."
		return 0
	fi
	if restart_and_wait "$BEFORE_BUILD"; then
		clear_journal
		discard_added
		record "$what, went back to $back"
		log "$back is running again. $(status_json)"
		return 0
	fi
	show_failure
	# The links are as they were before the switch, so the note has nothing left to say.
	# current.jar points at the build that should run, though it does not run now.
	clear_journal
	record "$what, and going back to $back failed too"
	log "Going back to $back failed too."
	return 2
}

# Ends the script after a switch that did not work. <code> is what switch_to returned.
give_up() { # <code> <what failed>
	local code=0
	case $1 in
		3)
			discard_added
			if [ -e "$JOURNAL" ]; then
				record "FAILED to $2: a link in $APP_DIR could not be changed, and the links could not be put back"
				die "Could not $2: a link in $APP_DIR could not be changed, and the links could not be put back: current.jar -> $(link_target current.jar), previous.jar -> $(link_target previous.jar). The service was not restarted. The next run of this script tries again."
			fi
			record "FAILED to $2: a link in $APP_DIR could not be changed. Nothing was changed"
			die "Could not $2: a link in $APP_DIR could not be changed. Nothing was changed, and the service was not restarted."
			;;
		4)
			discard_added
			record "FAILED to $2: a jar could not be read with $JAR_TOOL. Nothing was changed"
			die "Could not $2: a jar could not be read with $JAR_TOOL. Nothing was changed, and the service was not restarted."
			;;
	esac
	log "It did not come up within $START_TIMEOUT seconds."
	show_failure
	undo_switch "FAILED to $2" || code=$?
	if [ "$code" -eq 0 ]; then
		die "Could not $2. The build that ran before is running again."
	fi
	printf 'ERROR: Could not %s. The service is probably DOWN.\n' "$2" >&2 || true
	exit 2
}

# Deals with the switch that an earlier run left unfinished, because it was killed. If
# the build it switched to runs, the switch had got far enough. Otherwise it is undone,
# the way the run that started it would have undone it.
resume_unfinished() {
	local name="" want="" field
	{ read -r name && read -r BEFORE_CURRENT && read -r BEFORE_PREVIOUS && read -r ADDED; } < "$JOURNAL" || true
	for field in "$name" "$BEFORE_CURRENT" "$BEFORE_PREVIOUS" "$ADDED"; do
		case $field in
			*/*) die "$JOURNAL is damaged. Look at what current.jar and previous.jar point at, then delete it." ;;
		esac
	done
	if [ -z "$name" ]; then
		clear_journal
		return 0
	fi
	log "An earlier run of this script was cut off while switching to $name."

	BEFORE_BUILD=
	if [ -n "$BEFORE_CURRENT" ] && [ -f "$RELEASES/$BEFORE_CURRENT" ]; then
		BEFORE_BUILD=$(build_of "$RELEASES/$BEFORE_CURRENT") \
			|| die "$BEFORE_CURRENT cannot be read with $JAR_TOOL, so the switch that was cut off cannot be dealt with. Nothing was changed."
	fi
	if [ "$(link_target current.jar)" = "$name" ] && [ -f "$RELEASES/$name" ]; then
		want=$(build_of "$RELEASES/$name") \
			|| die "$name cannot be read with $JAR_TOOL, so the switch that was cut off cannot be dealt with. Nothing was changed."
		if [ -n "$want" ] && [ "$(service_build)" = "$want" ]; then
			clear_journal
			record "an earlier run was cut off while switching to $name, which is running"
			log "$name is running, so that switch had got far enough."
			RESUMED=finished
		fi
	fi
	if [ -z "$RESUMED" ]; then
		SWITCHING=$name
		if undo_switch "CUT OFF while switching to $name"; then
			RESUMED=undone
		else
			RESUMED=failed
		fi
		unshield
	fi
	SWITCHING=
	BEFORE_CURRENT=
	BEFORE_PREVIOUS=
	BEFORE_BUILD=
	ADDED=
}

# Runs when the script ends. A switch that is still under way then was cut short: the
# connection was lost, somebody pressed Ctrl-C, or a command failed. The new build was
# not seen running, so what ran before is put back.
on_exit() {
	local code=$?
	shield
	set +e
	if [ -n "$SWITCHING" ]; then
		log "Interrupted while switching to $SWITCHING."
		undo_switch "INTERRUPTED while switching to $SWITCHING"
	elif [ -z "$DONE" ]; then
		discard_added
	fi
	rm -rf -- "${WORK:?}"
	exit "$code"
}

# ---------------------------------------------------------------- commands

deploy() { # <branch>
	local branch=$1 url expected actual version commit built_from built_at name code=0

	if ! accepts "$branch"; then
		die "This server does not accept builds of '$branch'. It accepts: ${ALLOWED_BRANCHES:-nothing, set ALLOWED_BRANCHES in $CONF}"
	fi
	# The branch and the version become part of a file name.
	if ! [[ $branch =~ ^[A-Za-z0-9][A-Za-z0-9._-]*$ ]]; then
		die "The branch name '$branch' cannot be used in a file name. Nothing was changed."
	fi

	url=$DOWNLOAD_BASE/build-$branch
	log "Downloading the latest build of $branch from $url"
	fetch "$url/$JAR.sha256" "$WORK/$JAR.sha256"
	fetch "$url/$JAR" "$WORK/$JAR"

	expected=$(sed -n '1s/[[:space:]].*//p' "$WORK/$JAR.sha256")
	actual=$(sha256_of "$WORK/$JAR")
	if [ ${#expected} -ne 64 ] || [ "$expected" != "$actual" ]; then
		die "The checksum of the downloaded jar is wrong. Nothing was changed. If CI is publishing a build right now, try again in a minute."
	fi

	if ! inspect "$WORK/$JAR" > /dev/null; then
		die "The downloaded jar cannot be read with $JAR_TOOL. Nothing was changed."
	fi
	version=$(jar_property "$WORK/$JAR" version)
	commit=$(jar_property "$WORK/$JAR" commit)
	built_from=$(jar_property "$WORK/$JAR" branch)
	built_at=$(jar_property "$WORK/$JAR" time)
	if ! is_commit "$commit"; then
		die "The jar does not say which commit it was built from, so it was not built by CI. Nothing was changed."
	fi
	if [ "$built_from" != "$branch" ]; then
		die "The jar was built from '$built_from', not from '$branch'. Nothing was changed."
	fi
	if ! [[ $version =~ ^[A-Za-z0-9][A-Za-z0-9._-]*$ ]]; then
		die "The jar has the unusable version '$version'. Nothing was changed."
	fi
	if [ -z "$built_at" ]; then
		die "The jar does not say when it was built. Nothing was changed."
	fi
	log "It is version $version, commit ${commit:0:7} of $branch, built $built_at"

	# The name has all that tells one jar from another. The same commit built from develop
	# and from master gives two jars. So does a commit that CI builds a second time, and
	# the start of the checksum keeps those two apart.
	name=NDExQuery-$version-$branch-${commit:0:7}-${actual:0:8}.jar

	# Nothing to do only when this very jar is installed, is the one that was downloaded,
	# and is what the service itself reports. The commit on /status alone does not show
	# that: a jar that was started by hand reports it too. And a link that points at this
	# name does not show that the jar is there: a JVM goes on running without its file.
	if [ "$(link_target current.jar)" = "$name" ] && [ -f "$RELEASES/$name" ] \
		&& [ "$(sha256_of "$RELEASES/$name")" = "$actual" ] \
		&& [ "$(service_build)" = "$commit $branch $built_at" ]; then
		log "That build is already running. Nothing to do."
		DONE=yes
		return 0
	fi

	# A jar in releases/ is never written over: previous.jar may point at it, and it may
	# be the only way back.
	if [ -e "$RELEASES/$name" ]; then
		if [ "$(sha256_of "$RELEASES/$name")" != "$actual" ]; then
			die "releases/$name is here already and is not the jar that was downloaded. Nothing was changed. If that file is damaged, delete it and deploy again."
		fi
		# Its time becomes that of this deploy, which is what prune goes by.
		touch "$RELEASES/$name"
	else
		mv "$WORK/$JAR" "$RELEASES/$name"
		ADDED=$name
	fi

	switch_to "$name" || code=$?
	if [ "$code" -ne 0 ]; then
		give_up "$code" "deploy $name"
	fi
	# The deploy is done. What follows is bookkeeping, and a signal does not undo it.
	DONE=yes
	shield
	record "deployed $name (was ${BEFORE_CURRENT:-nothing})"
	prune || log "WARNING: old jars could not be deleted."
	log "Deployed. $(status_json)"
}

rollback() {
	local current previous commit built_from code=0
	current=$(link_target current.jar)
	previous=$(link_target previous.jar)
	if [ -z "$previous" ] || [ ! -f "$RELEASES/$previous" ]; then
		die "There is no previous build to go back to."
	fi
	if [ "$previous" = "$current" ]; then
		die "The previous build is the one that is installed: $current"
	fi

	# A rollback starts a build like a deploy does, so the same rule holds: only a build
	# of a branch this server accepts. The settings may have changed since that build was
	# deployed. A jar that CI did not build, which is the one a server had before its
	# first deploy, has no branch and is not held to this. But that is only known of a
	# jar that could be looked into.
	if ! inspect "$RELEASES/$previous" > /dev/null; then
		die "The previous build, $previous, cannot be read with $JAR_TOOL, so it is not known which branch it was built from. Nothing was changed."
	fi
	commit=$(jar_property "$RELEASES/$previous" commit)
	if is_commit "$commit"; then
		built_from=$(jar_property "$RELEASES/$previous" branch)
		if ! accepts "$built_from"; then
			die "The previous build, $previous, is a build of '$built_from', which this server does not accept. It accepts: ${ALLOWED_BRANCHES:-nothing}. Nothing was changed."
		fi
	fi

	# The two change places, so a second rollback undoes the first.
	log "Going back from ${current:-nothing} to $previous"
	switch_to "$previous" || code=$?
	if [ "$code" -ne 0 ]; then
		give_up "$code" "roll back to $previous"
	fi
	DONE=yes
	shield
	record "rolled back from ${current:-nothing} to $previous"
	log "Done. $(status_json)"
}

show_status() {
	local answer unfinished=""
	answer=$(status_json)
	log "Installed: $(link_target current.jar)"
	log "Previous:  $(link_target previous.jar)"
	log "Service:   $("$SYSTEMCTL" is-active "$SERVICE" 2> /dev/null || true)"
	log "Answers:   ${answer:-nothing on port $PORT}"
	if [ -n "$answer" ] && ! from_service "$answer"; then
		log "           That answer is NOT from $SERVICE. Another process holds port $PORT."
	fi
	log "Accepts:   $ALLOWED_BRANCHES"
	if [ -e "$JOURNAL" ]; then
		read -r unfinished < "$JOURNAL" || true
		log "Unfinished: an earlier run of this script was cut off while switching to $unfinished."
		log "           The next deploy or rollback deals with that first."
	fi
}

fetch() { # <url> <file>
	curl --fail --silent --show-error --location --proto-redir =https --retry 3 --max-time 600 \
		--output "$2" "$1" || die "Could not download $1. Nothing was changed. Has CI published a build of this branch?"
}

# ---------------------------------------------------------------- main

case ${1:-} in
	"" | -h | --help)
		usage
		exit 0
		;;
esac
[ $# -eq 1 ] || die "Expected one argument. Run $0 --help."

# The files belong to the user the service runs as.
if [ -n "$RUN_AS" ] && [ "$(id -un)" != "$RUN_AS" ]; then
	exec sudo -u "$RUN_AS" -- "$(readlink -f "${BASH_SOURCE[0]}")" "$@"
fi

for tool in curl sha256sum flock find sort; do
	command -v "$tool" > /dev/null || die "$tool is not installed."
done
[ -x "$JAR_TOOL" ] || die "The jar tool of a JDK was not found. Set JAVA_HOME in $CONF."
load_state=$("$SYSTEMCTL" show -p LoadState "$SERVICE" 2> /dev/null || true)
if [ "$load_state" != "LoadState=loaded" ]; then
	die "$SERVICE is not installed. See deploy/README.md in the repository."
fi

if [ "$1" = --status ]; then
	show_status
	exit 0
fi
case $1 in
	--rollback) ;;
	-*) die "Unknown option $1. Run $0 --help." ;;
esac

mkdir -p "$RELEASES" "$APP_DIR/logs"

# One deploy at a time. It waits a little, for a deploy that is just ending.
exec 9> "$APP_DIR/.deploy.lock"
flock -w 10 9 || die "Another deploy is running on this server."

# What an interrupted run left behind.
rm -rf -- "${RELEASES:?}"/.incoming.*
# On the same file system as releases/, so that the jar can be moved into place in one step.
WORK=$(mktemp -d "$RELEASES/.incoming.XXXXXX")

# A signal ends the script through on_exit, which puts back what ran before when a
# switch is under way. A closed pipe must not end it before that.
trap on_exit EXIT
unshield
trap '' PIPE

if [ -e "$JOURNAL" ]; then
	resume_unfinished
	# If the note is still there, the links could not be put back, and they do not say
	# which build ran. A deploy from here would take the wrong jar for it, write a new
	# note over this one, and could delete the jar that did run. So nothing else is done.
	if [ "$RESUMED" = failed ] && [ -e "$JOURNAL" ]; then
		printf 'ERROR: The switch that was cut off could not be undone, so nothing else was done. Find out why the links in %s cannot be changed, then run this script again.\n' "$APP_DIR" >&2 || true
		exit 2
	fi
fi

if [ "$1" = --rollback ]; then
	if [ "$RESUMED" = undone ]; then
		# Going back to what ran before that switch is what a rollback is for. One more
		# step back would be one too many.
		DONE=yes
		log "The switch that was cut off has been undone. Nothing more to roll back."
		exit 0
	fi
	rollback
else
	deploy "$1"
fi
