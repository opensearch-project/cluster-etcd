#!/usr/bin/env bash
#
# Copyright OpenSearch Software Foundation
# SPDX-License-Identifier: Apache-2.0
#
# Starts the control plane, configured from environment variables.
#
#   CP_PORT=9250 CP_STORE=file:///var/lib/cp bin/start-control-plane.sh
#
# Each variable maps to one command-line option. A variable that is unset or empty takes the default
# shown below; variables without a default are passed only when set (see bin/server --help):
#
#   CP_HOST               --host               bind address                      default 127.0.0.1
#   CP_PORT               --port               listen port, 0 for ephemeral      default 9200
#   CP_STORE              --store              persistence backend URI, e.g. file:///dir or zk://host:2181
#   CP_DATA_PATH          --data-path          shorthand for --store file://<dir> default ./data (only when
#                                                                                CP_STORE is not set)
#   CP_CLUSTER_NAME       --cluster-name       cluster_name reported by GET /    default opensearch
#   CP_CAPABILITIES       --capabilities       data plane capabilities file      (none)
#   CP_SETTINGS_REGISTRY  --settings-registry  data plane settings registry file (none)
#   CP_DUMP_ROUTES        --dump-routes        print the route table before starting, when "true"
#                                                                                default false
#
# This script starts the JVM itself, with every jar in lib/ on the classpath, rather than running bin/server, whose
# classpath lists only the jars the archive was built with. So a store backend (zk://, etcd://) works when its jars
# are copied into lib/, as in the container image, as well as when they were built in with -PstoreJars.
#
# JVM options go in JAVA_OPTS or SERVER_OPTS, split on whitespace (no quoting). Arguments given to this script are
# appended after the ones built from the environment.

set -euo pipefail

bin_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
lib_dir="$(cd "${bin_dir}/../lib" 2>/dev/null && pwd)" || { echo "Library directory not found: ${bin_dir}/../lib" >&2; exit 1; }

if [ -n "${JAVA_HOME:-}" ]; then
  java_cmd="${JAVA_HOME}/bin/java"
  [ -x "${java_cmd}" ] || { echo "JAVA_HOME is set to an invalid directory: ${JAVA_HOME}" >&2; exit 1; }
else
  java_cmd="$(command -v java)" || { echo "JAVA_HOME is not set and no 'java' was found on PATH" >&2; exit 1; }
fi

if [ -n "${CP_STORE:-}" ] && [ -n "${CP_DATA_PATH:-}" ]; then
  echo "Set CP_STORE or CP_DATA_PATH, not both" >&2
  exit 2
fi

# Defaults, applied when a variable is unset or empty. They match the server's built-in defaults but are
# spelled out here so the effective configuration is visible in one place. CP_DATA_PATH is defaulted only
# when CP_STORE is not set, since the two are mutually exclusive.
: "${CP_HOST:=127.0.0.1}"
: "${CP_PORT:=9200}"
: "${CP_CLUSTER_NAME:=opensearch}"
: "${CP_DUMP_ROUTES:=false}"
if [ -z "${CP_STORE:-}" ]; then
  : "${CP_DATA_PATH:=./data}"
fi

args=()
add_option() {
  # $1 option, $2 value; skipped when the value is empty.
  [ -n "$2" ] && args+=("$1" "$2")
  return 0
}

# The server uses --store whenever it is given and only otherwise looks at --data-path, so an environment --store
# would silently beat a --data-path argument. Arguments win over the environment, so leave it out in that case.
store_from_env="${CP_STORE:-}"
for arg in "$@"; do
  [ "${arg}" = "--data-path" ] && store_from_env=""
done

add_option --host "${CP_HOST}"
add_option --port "${CP_PORT}"
add_option --store "${store_from_env}"
add_option --data-path "${CP_DATA_PATH:-}"
add_option --cluster-name "${CP_CLUSTER_NAME}"
add_option --capabilities "${CP_CAPABILITIES:-}"
add_option --settings-registry "${CP_SETTINGS_REGISTRY:-}"
case "${CP_DUMP_ROUTES}" in
  true) args+=(--dump-routes) ;;
  false) ;;
  *) echo "CP_DUMP_ROUTES must be true or false, got '${CP_DUMP_ROUTES}'" >&2; exit 2 ;;
esac

# Files are checked here because a typo in a path otherwise surfaces as a stack trace from the JVM.
for var in CP_CAPABILITIES CP_SETTINGS_REGISTRY; do
  file="${!var:-}"
  [ -z "${file}" ] || [ -f "${file}" ] || { echo "${var}: no such file: ${file}" >&2; exit 2; }
done

# exec so that signals sent to this script (e.g. by a process supervisor) reach the JVM directly. The unquoted
# option variables are split on whitespace on purpose; "lib/*" is expanded by the JVM, not the shell.
# shellcheck disable=SC2086
exec "${java_cmd}" ${JAVA_OPTS:-} ${SERVER_OPTS:-} -cp "${lib_dir}/*" org.opensearch.controlplane.Main \
  ${args[@]+"${args[@]}"} "$@"
