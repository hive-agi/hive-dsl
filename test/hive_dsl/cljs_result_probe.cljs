(ns hive-dsl.cljs-result-probe
  "Cold-compile probe for hive-dsl.result under ClojureScript.

   Every macro-time host probe in hive-dsl.result is a `resolve` the CLJS
   analyzer must not see: in ClojureScript `resolve` is a compile-time macro
   over its quoted symbol, so it resolves a JVM-only name and warns. The
   warning appears only on a COLD compile of a namespace that expands those
   macros, which is why scripts/cljs-check.sh builds this file from scratch
   and compiles it on every run.

   The forms below reach all three probe sites: rescue -> host-catch-all and
   host-meta-check (map fallback, which must take metadata), try-effect ->
   host-exception, try-effect-throwable* -> host-catch-all. They are executed
   under node too, so the probe proves behaviour, not only silence."
  (:require [hive-dsl.result :as r]))

(defn catch-all []
  (r/rescue :fallback (throw (js/Error. "boom"))))

(defn catch-throwable []
  (r/try-effect-throwable* :effect/boom (throw (js/Error. "boom"))))

(defn catch-exception []
  (r/try-effect (throw (js/Error. "boom"))))

(defn meta-check-on []
  (meta (r/rescue {} (throw (js/Error. "boom")))))

(defn -main [& _]
  (let [got {:catch-all       (catch-all)
             :catch-throwable (r/err? (catch-throwable))
             :catch-exception (r/err? (catch-exception))
             :meta-on-map     (some? (meta-check-on))
             :meta-on-scalar  (some? (meta ((fn [] (r/rescue 1 (throw (js/Error. "boom")))))))}]
    (prn got)
    (when-not (= {:catch-all       :fallback
                  :catch-throwable true
                  :catch-exception true
                  :meta-on-map     true
                  :meta-on-scalar  false}
                 got)
      (println "probe MISMATCH")
      (.exit js/process 1))))

(set! *main-cli-fn* -main)
