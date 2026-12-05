#!/usr/bin/env bash
# The COLD ClojureScript compile gate.
#
# hive-dsl is a .cljc library: its macros pick a host form at macroexpansion
# time. In ClojureScript `resolve` is a compile-time macro over its quoted
# symbol, so a bare `(resolve 'clojure.lang.IObj)` in a .cljc helper makes the
# analyzer resolve a name that only exists on the JVM and warn -- on every
# consumer, forever, even though the helper itself never runs on that host.
# The compiler exits 0 on those warnings, so only a gate catches a regression.
#
# COLD BY CONSTRUCTION: a namespace the compiler does not recompile prints no
# warning, so a warm run proves nothing. The output directory is removed and
# the compiler gets a fresh AOT cache under a fresh user.home, removed on exit.
# (:aot-cache false was measured too: it prints the same warnings but locates
# them under the relative .cljs_node_repl/.)
#
# EVERYTHING SCRATCH LIVES IN target/, never /tmp: target/cljs-cold is wiped
# per run, and target/cljs-cold-home is the throwaway user.home the analyzer
# writes its cache under (git-ignored with the rest of target/).
#
# The compiled namespace is test/hive_dsl/cljs_result_probe.cljs: it expands
# every host-sensitive macro in hive-dsl.result and then runs them under node,
# so the gate proves behaviour, not just silence.
#
# CLJ names the launcher (default: clojure); it must accept -J options, as
# clojure and hive-clj do. A CLJ that is not executable -- an exported
# directory is the common case -- falls back to clojure on PATH.
set -uo pipefail
cd "$(dirname "$0")/.."

clj=${CLJ:-clojure}
command -v "$clj" >/dev/null 2>&1 || clj=clojure
command -v "$clj" >/dev/null 2>&1 || { echo "cljs-cold: FAILED: no usable launcher (CLJ='${CLJ:-}', clojure not on PATH)" >&2; exit 2; }

home=target/cljs-cold-home
out=target/cljs-cold.log
rm -rf "$home" .cljs_node_repl target/cljs-cold
mkdir -p "$home" target
"$clj" "-J-Duser.home=$home" -M:cljs-cold >"$out" 2>&1
status=$?
cat "$out"
if [ "$status" -ne 0 ]; then
  echo "cljs-cold: compiler output kept at $out"
  echo "cljs-cold: FAILED: the compiler exited $status"
  exit "$status"
fi

warnings=$(grep -c '^WARNING: ' "$out" || true)
if [ "$warnings" -ne 0 ]; then
  echo "cljs-cold: FAILED: $warnings cold ClojureScript warning(s), output at $out"
  exit 1
fi

# The expansion must also still mean what it did: the probe executes each
# macro and exits non-zero on a wrong shape.
node target/cljs-cold/main.js || { echo "cljs-cold: FAILED: the probe misbehaved under node"; exit 1; }

echo "cljs-cold: 0 warnings, probe OK"
