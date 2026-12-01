(ns hive-dsl.cljs-check
  "ClojureScript (node target, no browser) proof for the ADT surface.

   Run:  clojure -M:cljs        (or  bb test:cljs)

   1. compiles hive-dsl.cljs-runner, which loads the generated legal ADT
      namespace plus hive-dsl.adt-fixture-test, and runs it under node;
   2. compiles a consumer namespace whose adt-case misses an arm and asserts
      the compiler refuses it, naming the missing arm;
   3. recompiles ONLY a consumer against an unchanged, cache-reused defadt
      namespace, the incremental-build shape of a shadow-cljs watch."
  (:require [clojure.java.io :as io]
            [clojure.string :as str]
            [cljs.build.api :as b])
  (:import (java.io File)))

(def ^:private root "target/cljs-check")

(defn- opts
  [dir main]
  {:main main
   :target :nodejs
   :optimizations :none
   :output-to (str root "/" dir "/main.js")
   :output-dir (str root "/" dir "/out")
   :verbose false})

(defn- chain-text
  "Messages of the whole cause chain, so a wrapped CompilerException still
   shows the macro's own message."
  [^Throwable t]
  (->> (iterate #(.getCause ^Throwable %) t)
       (take-while some?)
       (map #(str (.getMessage ^Throwable %)))
       (str/join " | ")))

(defn- run-node
  [js]
  (let [pb (doto (ProcessBuilder. ^java.util.List ["node" js])
             (.inheritIO))]
    (.waitFor (.start pb))))

(defn- write-ns!
  [^File dir ns-sym body]
  (let [f (io/file dir (str (str/replace (name ns-sym) "-" "_") ".cljs"))]
    (io/make-parents f)
    (spit f body)
    f))

(def ^:private consumer-head
  "(ns cons.corpo (:require [hive-dsl.adt :as adt] [legal.domain.generated.legal.adt :as legal]))\n")

(def ^:private exhaustive-body
  (str consumer-head
       "(defn label [v] (adt/adt-case LegalV1InvarianteCorpo v
  :legal.v1.invariante.corpo/conservada 1
  :legal.v1.invariante.corpo/simetria 2
  :legal.v1.invariante.corpo/vedacao 3
  :legal.v1.invariante.corpo/obrigacao 4))
(defn -main [& _] (println \"consumer-ok\" (label (legal/legal-v1-invariante-corpo :legal.v1.invariante.corpo/vedacao {:value {}}))))
(set! *main-cli-fn* -main)\n"))

(def ^:private missing-arm-body
  (str consumer-head
       "(defn label [v] (adt/adt-case LegalV1InvarianteCorpo v
  :legal.v1.invariante.corpo/conservada 1
  :legal.v1.invariante.corpo/simetria 2
  :legal.v1.invariante.corpo/vedacao 3))
(set! *main-cli-fn* (fn [& _] (label {})))\n"))

(defn- fresh-dir
  [name]
  (let [d (io/file root name)]
    (doseq [f (reverse (file-seq d))] (.delete ^File f))
    (.mkdirs d)
    d))

(defn- phase-suite []
  (println "== phase 1: fixture suite under node")
  (b/build (b/inputs "test/hive_dsl/cljs_runner.cljs") (opts "suite" 'hive-dsl.cljs-runner))
  (zero? (run-node (str root "/suite/main.js"))))

(defn- phase-missing-arm []
  (println "== phase 2: a missing adt-case arm must fail the compile")
  (let [src (fresh-dir "bad-src")]
    (write-ns! src 'cons.corpo missing-arm-body)
    (let [msg (try (b/build (b/inputs "test/legal" (str src))
                            (opts "bad" 'cons.corpo))
                   nil
                   (catch Throwable t (chain-text t)))]
      (println "   compiler said:" (some-> msg (subs 0 (min 300 (count msg)))))
      (boolean (and msg (str/includes? msg "Non-exhaustive adt-case")
                    (str/includes? msg "legal.v1.invariante.corpo/obrigacao"))))))

(defn- phase-incremental []
  (println "== phase 3: consumer recompiled against a cache-reused defadt ns")
  (let [src (fresh-dir "inc-src")
        o (opts "inc" 'cons.corpo)
        build! #(b/build (b/inputs "test/legal" (str src)) o)]
    (write-ns! src 'cons.corpo exhaustive-body)
    (build!)
    (let [ok1 (zero? (run-node (:output-to o)))
          _ (Thread/sleep 1100)
          _ (write-ns! src 'cons.corpo (str exhaustive-body ";; touched\n"))
          ;; a fresh macro registry is what a new compiler process has: the
          ;; unchanged legal ns is cache-reused and its defadt is not expanded.
          _ (reset! @(requiring-resolve 'hive-dsl.adt/registry) {})
          ok2 (try (build!) (zero? (run-node (:output-to o)))
                   (catch Throwable t
                     (println "   incremental build failed:" (chain-text t))
                     false))]
      (and ok1 ok2))))

(defn -main [& _]
  (let [results [[:suite (phase-suite)]
                 [:missing-arm-refused (phase-missing-arm)]
                 [:incremental-consumer (phase-incremental)]]]
    (println "\ncljs-check:" (pr-str results))
    (shutdown-agents)
    (System/exit (if (every? second results) 0 1))))
