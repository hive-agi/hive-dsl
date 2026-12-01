(ns hive-dsl.bb-runner
  "babashka driver for the ADT fixture proof. Run: bb test:bb"
  (:require [clojure.test :as t]
            [hive-dsl.adt-fixture-test]))

(defn -main [& _]
  (let [{:keys [fail error]} (t/run-tests 'hive-dsl.adt-fixture-test)]
    (System/exit (if (zero? (+ fail error)) 0 1))))
