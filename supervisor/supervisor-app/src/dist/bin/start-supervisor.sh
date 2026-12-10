#!/usr/bin/env bash
#
# Copyright OpenSearch Software Foundation
# SPDX-License-Identifier: Apache-2.0
#
# Starts the supervisor, configured from environment variables.
#
#   SUPERVISOR_STORE=etcd://localhost:2379/opensearch SUPERVISOR_WRITE=true bin/start-supervisor.sh
#
# The supervisor reads every option from the environment itself: --lease-ttl is SUPERVISOR_LEASE_TTL, and so on
# (see bin/supervisor-app --help for the full list). SUPERVISOR_STORE, the desired-state store URI, has no default
# and is required: the supervisor fails fast when it is missing, rather than opening a directory nobody named.
# This script fills in defaults for the variables below when they are unset or empty, so the effective
# configuration is visible in one place:
#
#   SUPERVISOR_WRITE      --write      write assignments, when "true" default false (read-only)
#   SUPERVISOR_INTERVAL   --interval   time between passes            default 2s
#   SUPERVISOR_LEASE_TTL  --lease-ttl  pool lease lifetime            default 15s
#   SUPERVISOR_LOG_LEVEL  --log-level  error, warn, info or debug     default info
#
# SUPERVISOR_ID is deliberately not defaulted here: the supervisor's own default, <host>-<pid>, is unique per
# process, which is a correctness requirement (two processes sharing an id both write to the same pool).
#
# Only the file:// backend is built in. An etcd:// or zk:// store needs its jars built into the archive, with
# -PstoreJars=<coordinate> at build time (see the README). bin/supervisor-app's classpath lists the jars it was
# built with, so a jar copied into lib/ afterwards is not seen and the store fails with "no store provider".
#
# JVM options go in JAVA_OPTS or SUPERVISOR_APP_OPTS, which bin/supervisor-app reads. Arguments given to this
# script are passed through and win over the environment, e.g. --max-passes=5 or --define-pool=default.

set -euo pipefail

bin_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
launcher="${bin_dir}/supervisor-app"
[ -x "${launcher}" ] || { echo "Launcher not found: ${launcher}" >&2; exit 1; }

# ':=' also replaces an empty value, which the supervisor would otherwise reject as e.g. a duration with no unit.
: "${SUPERVISOR_WRITE:=false}"
: "${SUPERVISOR_INTERVAL:=2s}"
: "${SUPERVISOR_LEASE_TTL:=15s}"
: "${SUPERVISOR_LOG_LEVEL:=info}"
export SUPERVISOR_WRITE SUPERVISOR_INTERVAL SUPERVISOR_LEASE_TTL SUPERVISOR_LOG_LEVEL

# SUPERVISOR_WRITE is not validated here: the supervisor does it, case-insensitively, and only for the value it ends
# up using. A check in this script would reject e.g. TRUE, and would also block a valid --write=... argument because
# of a stale environment value.

# exec so that signals sent to this script (e.g. by a process supervisor) reach the JVM directly, which matters
# here: the shutdown hook releases this process's pool leases, and without it they are held until they expire.
exec "${launcher}" "$@"
