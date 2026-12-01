(ns hive-dsl.cljs-runner
  (:require [cljs.test :as t]
            [hive-dsl.adt-fixture-test]))

(defmethod t/report [:cljs.test/default :end-run-tests]
  [m]
  (println "\nRan" (:test m) "tests containing"
           (+ (:pass m) (:fail m) (:error m)) "assertions.")
  (println (:fail m) "failures," (:error m) "errors.")
  (.exit js/process (if (t/successful? m) 0 1)))

(defn -main [& _]
  (t/run-tests 'hive-dsl.adt-fixture-test))

(set! *main-cli-fn* -main)
