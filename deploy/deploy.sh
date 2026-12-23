#!/bin/bash
#
# Installs a build of the NDEx query service on this server and restarts it.
#
#   deploy.sh <branch>     Install the latest build that CI published for a branch.
#   deploy.sh --rollback   Go back to the build that ran before the last deploy.
#   deploy.sh --status     Show what is installed and what is running.
#
# A build is installed only if its checksum is right and it says that CI built
# it from <branch>. After the restart the script waits until /status reports the
# commit of that build. If it does not, the build that ran before is put back.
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

# ---------------------------------------------------------------- helpers

log() { printf '%s\n' "$*"; }

die() { printf 'ERROR: %s\n' "$*" >&2; exit 1; }

# Adds a line to deploy.log: when, who, what.
record() {
	printf '%s %s %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "${SUDO_USER:-$(id -un)}" "$*" >> "$APP_DIR/deploy.log"
}

usage() {
	sed -n '3,7p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
	log ""
	log "Branches this server accepts: ${ALLOWED_BRANCHES:-none, set ALLOWED_BRANCHES in $CONF}"
}

# What the running service answers on /status, or nothing if it does not answer.
status_json() {
	curl --fail --silent --max-time 5 "http://localhost:$PORT/query/v1/status" 2>/dev/null || true
}

# The commit the running service reports, or nothing.
running_commit() {
	status_json | sed -n 's/.*"commit"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p'
}

is_commit() { [[ $1 =~ ^[0-9a-f]{40}$ ]]; }

# Prints a value from the build properties inside a jar, or nothing if the jar has none.
jar_property() { # <path of the jar> <key>
	local dir
	dir=$(mktemp -d "$WORK/properties.XXXXXX")
	(cd "$dir" && "$JAR_TOOL" xf "$1" "$BUILD_PROPERTIES") > /dev/null 2>&1 || true
	if [ -f "$dir/$BUILD_PROPERTIES" ]; then
		sed -n "s/^$2=//p" "$dir/$BUILD_PROPERTIES" | tr -d '\r' | sed -n '1p'
	fi
}

# The commit a jar in releases/ must report once it runs. Nothing for a jar from
# before the service reported its build.
commit_of() { # <file name in releases/>
	local commit
	commit=$(jar_property "$RELEASES/$1" commit)
	if is_commit "$commit"; then
		printf '%s\n' "$commit"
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
point() { # <link name> <file name in releases/>
	ln -sfn "releases/$2" "$APP_DIR/$1.new"
	mv -T "$APP_DIR/$1.new" "$APP_DIR/$1"
}

# Restarts the service and waits until it answers on /status with the commit given.
# Without a commit, any answer from the running service will do.
restart_and_wait() { # [<commit>]
	local want=${1:-} deadline
	# show_failure compares the log of the service with the time of this file.
	touch "$WORK/restarted"
	# 9>&- keeps the lock of this deploy from being inherited by whatever gets started.
	# shellcheck disable=SC2086
	$SUDO "$SYSTEMCTL" restart "$SERVICE" 9>&- || return 1
	deadline=$(($(date +%s) + START_TIMEOUT))
	while [ "$(date +%s)" -lt "$deadline" ]; do
		sleep 1
		# Not active means it is still starting, or it failed and systemd will start it again.
		"$SYSTEMCTL" is-active --quiet "$SERVICE" || continue
		if [ -n "$want" ]; then
			if [ "$(running_commit)" = "$want" ]; then return 0; fi
		elif [ -n "$(status_json)" ]; then
			return 0
		fi
	done
	return 1
}

# Shows why the service did not start.
show_failure() {
	local latest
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
	if [ -n "$(status_json)" ] && ! "$SYSTEMCTL" is-active --quiet "$SERVICE"; then
		log "Port $PORT is answered by a process that $SERVICE did not start: $(status_json)"
		log "Stop that process, then deploy again."
	fi
}

# Deletes the oldest jars in releases/, keeping the newest $KEEP and the ones in use.
prune() {
	local current previous count=0 name
	current=$(link_target current.jar)
	previous=$(link_target previous.jar)
	while IFS= read -r name; do
		count=$((count + 1))
		if [ "$count" -le "$KEEP" ] || [ "$name" = "$current" ] || [ "$name" = "$previous" ]; then
			continue
		fi
		log "Deleting the old build $name"
		rm -f -- "$RELEASES/$name"
	done < <(find "$RELEASES" -maxdepth 1 -type f -name '*.jar' -printf '%T@ %f\n' | sort -rn | sed 's/^[^ ]* //')
}

# ---------------------------------------------------------------- commands

deploy() { # <branch>
	local branch=$1 allowed=no candidate url expected actual version commit built_from built_at name old

	for candidate in $ALLOWED_BRANCHES; do
		if [ "$candidate" = "$branch" ]; then allowed=yes; fi
	done
	if [ "$allowed" = no ]; then
		die "This server does not accept builds of '$branch'. It accepts: ${ALLOWED_BRANCHES:-nothing, set ALLOWED_BRANCHES in $CONF}"
	fi

	url=$DOWNLOAD_BASE/build-$branch
	log "Downloading the latest build of $branch from $url"
	fetch "$url/$JAR.sha256" "$WORK/$JAR.sha256"
	fetch "$url/$JAR" "$WORK/$JAR"

	expected=$(sed -n '1s/[[:space:]].*//p' "$WORK/$JAR.sha256")
	actual=$(sha256sum "$WORK/$JAR" | sed 's/[[:space:]].*//')
	if [ ${#expected} -ne 64 ] || [ "$expected" != "$actual" ]; then
		die "The checksum of the downloaded jar is wrong. Nothing was changed. If CI is publishing a build right now, try again in a minute."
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
	# The version becomes part of a file name.
	if ! [[ $version =~ ^[A-Za-z0-9][A-Za-z0-9._-]*$ ]]; then
		die "The jar has the unusable version '$version'. Nothing was changed."
	fi
	log "It is version $version, commit ${commit:0:7} of $branch, built $built_at"

	if [ "$(running_commit)" = "$commit" ]; then
		log "That build is already running. Nothing to do."
		return 0
	fi

	name=NDExQuery-$version-${commit:0:7}.jar
	old=$(link_target current.jar)
	# A rename, so a jar that a running JVM has open is replaced without being written to.
	mv -f "$WORK/$JAR" "$RELEASES/$name"
	point current.jar "$name"

	log "Restarting $SERVICE"
	if restart_and_wait "$commit"; then
		if [ -n "$old" ] && [ "$old" != "$name" ]; then
			point previous.jar "$old"
		fi
		record "deployed $name from $branch (was ${old:-nothing})"
		prune
		log "Deployed. $(status_json)"
		return 0
	fi

	log "The new build did not come up within $START_TIMEOUT seconds."
	show_failure
	if [ -z "$old" ] || [ "$old" = "$name" ] || [ ! -f "$RELEASES/$old" ]; then
		record "FAILED to deploy $name from $branch, and there was no build to go back to"
		log "ERROR: There is no previous build to go back to. The service is probably DOWN." >&2
		exit 2
	fi

	log "Going back to $old"
	point current.jar "$old"
	if restart_and_wait "$(commit_of "$old")"; then
		rm -f -- "$RELEASES/$name"
		record "FAILED to deploy $name from $branch, went back to $old"
		die "The deploy failed. $old is running again. $(status_json)"
	fi
	show_failure
	record "FAILED to deploy $name from $branch, and going back to $old failed too"
	log "ERROR: The deploy failed and so did going back to $old. The service is probably DOWN." >&2
	exit 2
}

rollback() {
	local current previous
	current=$(link_target current.jar)
	previous=$(link_target previous.jar)
	if [ -z "$previous" ] || [ ! -f "$RELEASES/$previous" ]; then
		die "There is no previous build to go back to."
	fi
	if [ "$previous" = "$current" ]; then
		die "The previous build is the one that is installed: $current"
	fi

	log "Going back from ${current:-nothing} to $previous"
	point current.jar "$previous"
	if restart_and_wait "$(commit_of "$previous")"; then
		# The two change places, so a second rollback undoes the first.
		if [ -n "$current" ]; then
			point previous.jar "$current"
		fi
		record "rolled back from ${current:-nothing} to $previous"
		log "Done. $(status_json)"
		return 0
	fi

	log "$previous did not come up within $START_TIMEOUT seconds."
	show_failure
	if [ -n "$current" ] && [ -f "$RELEASES/$current" ]; then
		log "Returning to $current"
		point current.jar "$current"
		if restart_and_wait "$(commit_of "$current")"; then
			record "FAILED to roll back to $previous, $current is running again"
			die "The rollback failed. $current is running again."
		fi
	fi
	record "FAILED to roll back to $previous, and the service did not come back"
	log "ERROR: The rollback failed. The service is probably DOWN." >&2
	exit 2
}

show_status() {
	local answer
	answer=$(status_json)
	log "Installed: $(link_target current.jar)"
	log "Previous:  $(link_target previous.jar)"
	log "Service:   $("$SYSTEMCTL" is-active "$SERVICE" 2> /dev/null || true)"
	log "Answers:   ${answer:-nothing on port $PORT}"
	log "Accepts:   $ALLOWED_BRANCHES"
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

mkdir -p "$RELEASES" "$APP_DIR/logs"

# One deploy at a time.
exec 9> "$APP_DIR/.deploy.lock"
flock -n 9 || die "Another deploy is running on this server."

# What an interrupted run left behind.
rm -rf "$RELEASES"/.incoming.*
# On the same file system as releases/, so that the jar can be moved into place in one step.
WORK=$(mktemp -d "$RELEASES/.incoming.XXXXXX")
trap 'rm -rf "$WORK"' EXIT

case $1 in
	--rollback) rollback ;;
	-*) die "Unknown option $1. Run $0 --help." ;;
	*) deploy "$1" ;;
esac
