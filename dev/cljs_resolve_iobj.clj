(ns dev.cljs-resolve-iobj
  "REPL probe for CLJS-RESOLVE-IOBJ: the macro-time host probes in
   hive-dsl.result, read from the JVM build the macros actually expand on.

   Every helper here is private, so it is reached through the var. Run from a
   :dev REPL:

     (require 'dev.cljs-resolve-iobj)
     (dev.cljs-resolve-iobj/check)

   `check` prints the two host branches for all three probe sites and returns
   a boolean. It asserts what the .cljs cold gate cannot: that the CLJS branch
   is chosen from the `cljs?` flag alone, and the JVM branch is byte-for-byte
   what it was before the reader conditional (`Throwable`, `clojure.lang.IObj`,
   `Exception`)."
  (:require [clojure.pprint :as pp]
            [hive-dsl.result]))

(defn- call [sym & args]
  (apply @(resolve sym) args))

(defn- helper [n]
  (symbol "hive-dsl.result" (name n)))

(defn branches
  "The chosen form at every probe site, for both a CLJS and a JVM expansion."
  []
  {:catch-all {:cljs (call (helper 'host-catch-all) true)
               :jvm  (call (helper 'host-catch-all) false)}
   :meta-check {:cljs (call (helper 'host-meta-check) true 'x)
                :jvm  (call (helper 'host-meta-check) false 'x)}
   :clause {:cljs (call (helper 'clause-catch-sym) true 'js/Error)
            :jvm  (call (helper 'clause-catch-sym) false 'java.io.IOException)
            :else-jvm (call (helper 'clause-catch-sym) false :else)}})

(def ^:private expected
  {:catch-all  {:cljs :default :jvm 'Throwable}
   :meta-check {:cljs '(satisfies? cljs.core/IWithMeta x)
                :jvm  '(instance? clojure.lang.IObj x)}
   :clause     {:cljs 'js/Error :jvm 'java.io.IOException :else-jvm 'Exception}})

(defn check
  "Print the branches and whether they are the expected ones. Returns that."
  []
  (let [got (branches)]
    (pp/pprint got)
    (let [ok? (= expected got)]
      (println (if ok? "branches OK" "branches CHANGED"))
      ok?)))
