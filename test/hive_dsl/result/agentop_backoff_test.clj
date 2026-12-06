(ns hive-dsl.result.agentop-backoff-test
  "hive-dsl.result.agentop/backoff-delay-ms reproduces, by options alone,
   each of the six backoff formulas the hive repositories carry today.

   Each example test pins attempts 0 to 6 twice: against the literal values
   and against a verbatim copy of the formula as it stands in its repository
   (the `ref-*` fns), so a drift on either side is visible. The properties
   cover the whole option space: never negative, never above the cap (plus
   the jitter share when jitter is on), non-decreasing without jitter."
  (:require [clojure.test :refer [deftest is testing]]
            [clojure.test.check.clojure-test :refer [defspec]]
            [clojure.test.check.generators :as gen]
            [clojure.test.check.properties :as prop]
            [hive-dsl.result :as r]
            [hive-dsl.result.agentop :as a]))

;; Copyright (C) 2026 Pedro Gomes Branquinho (BuddhiLW) <pedrogbranquinho@gmail.com>
;;
;; SPDX-License-Identifier: MIT

(def ^:private attempts (range 0 7))

(defn- schedule
  "backoff-delay-ms over attempts 0..6."
  [opts]
  (mapv #(a/backoff-delay-ms % opts) attempts))

;; =============================================================================
;; Verbatim copies of the six formulas (randomness passed in as `r`)
;; =============================================================================

(defn- ref-agent
  "hive-agent.loop.retry/calculate-retry-delay, (rand) replaced by r."
  [attempt {:keys [initial-delay-ms max-delay-ms backoff-multiplier jitter-factor]} r]
  (let [base   (* initial-delay-ms (Math/pow backoff-multiplier attempt))
        capped (min base max-delay-ms)
        jitter (* capped jitter-factor r)]
    (long (+ capped jitter))))

(defn- ref-ci
  "hive-git.ci/backoff-ms with backoff-base-ms 60000, backoff-max-ms 1800000."
  [failures jitter]
  (let [n    (max 1 (long failures))
        base (min 1800000 (* 60000 (bit-shift-left 1 (min 20 (dec n)))))]
    (long (+ base (* base 0.25 (double jitter))))))

(defn- ref-depsync
  "hive-git.depsync/backoff-ms."
  [base attempt]
  (* (long base) (bit-shift-left 1 (long attempt))))

(defn- ref-triage
  "hive-git.triage/backoff-delay-ms."
  [{:keys [base-ms factor max-ms] :or {base-ms 60000 factor 2 max-ms 1800000}} attempt]
  (let [n (max 1 (long (or attempt 1)))]
    (long (min (double max-ms) (* (double base-ms) (Math/pow (double factor) (double (dec n))))))))

(defn- ref-synthesis
  "hive-knowledge.crystal.synthesis/synthesis-backoff-ms."
  [base retry-index]
  (min 5000 (* (long base) (bit-shift-left 1 retry-index))))

(defn- ref-chain
  "hive-mcp.transport.chain/backoff-delay."
  [retry failed]
  (let [b (:backoff-ms retry)]
    (if (seq b)
      (nth b (min (max 0 (dec failed)) (dec (count b))))
      0)))

;; =============================================================================
;; One example test per formula
;; =============================================================================

(def ^:private agent-opts
  "hive-agent.loop.retry/default-llm-retry-opts, minus :max-retries."
  {:initial-delay-ms 1000 :max-delay-ms 30000 :backoff-multiplier 2.0 :jitter-factor 0.2})

(deftest reproduces-hive-agent-calculate-retry-delay
  (doseq [[r expected] [[0.0 [1000 2000 4000 8000 16000 30000 30000]]
                        [0.5 [1100 2200 4400 8800 17600 33000 33000]]
                        [0.999 (mapv #(ref-agent % agent-opts 0.999) attempts)]]]
    (testing (str "draw " r)
      (let [opts {:base-ms 1000 :factor 2.0 :max-ms 30000
                  :jitter 0.2 :rand-fn (constantly r)}]
        (is (= expected (mapv #(ref-agent % agent-opts r) attempts)))
        (is (= expected (schedule opts)))))))

(deftest reproduces-hive-git-ci-backoff-ms
  (doseq [[j expected] [[0.0 [60000 60000 120000 240000 480000 960000 1800000]]
                        [0.5 [67500 67500 135000 270000 540000 1080000 2025000]]
                        [0.999 (mapv #(ref-ci % 0.999) attempts)]]]
    (testing (str "jitter " j)
      (let [opts {:base-ms 60000 :factor 2 :max-ms 1800000 :first-attempt 1
                  :jitter 0.25 :rand-fn (constantly j)}]
        (is (= expected (mapv #(ref-ci % j) attempts)))
        (is (= expected (schedule opts)))))))

(deftest reproduces-hive-git-depsync-backoff-ms
  (let [expected [60000 120000 240000 480000 960000 1920000 3840000]]
    (is (= expected (mapv #(ref-depsync 60000 %) attempts)))
    (is (= expected (schedule {:base-ms 60000 :factor 2})))))

(deftest reproduces-hive-git-triage-backoff-delay-ms
  (let [expected [60000 60000 120000 240000 480000 960000 1800000]]
    (is (= expected (mapv #(ref-triage {} %) attempts)))
    (is (= expected (schedule {:base-ms 60000 :factor 2 :max-ms 1800000
                               :first-attempt 1}))))
  (testing "a non-default triage backoff map"
    (let [bk {:base-ms 1000 :factor 3 :max-ms 50000}]
      (is (= (mapv #(ref-triage bk %) attempts)
             (schedule {:base-ms 1000 :factor 3 :max-ms 50000 :first-attempt 1}))))))

(deftest reproduces-hive-knowledge-synthesis-backoff-ms
  (let [expected [250 500 1000 2000 4000 5000 5000]]
    (is (= expected (mapv #(ref-synthesis 250 %) attempts)))
    (is (= expected (schedule {:base-ms 250 :factor 2 :max-ms 5000})))))

(deftest reproduces-hive-mcp-transport-chain-backoff-delay
  (testing "default-spec :retry table, the last value repeats"
    (let [expected [200 200 1000 5000 5000 5000 5000]]
      (is (= expected (mapv #(ref-chain {:backoff-ms [200 1000 5000]} %) attempts)))
      (is (= expected (schedule {:table [200 1000 5000] :first-attempt 1})))))
  (testing "an empty table is 0"
    (is (= (vec (repeat 7 0)) (mapv #(ref-chain {:backoff-ms []} %) attempts)))
    (is (= (vec (repeat 7 0)) (schedule {:table [] :first-attempt 1})))))

;; -----------------------------------------------------------------------------
;; hive-ingestor: four more copies, every one 1-based
;; -----------------------------------------------------------------------------

(def ^:private one-based (range 1 8))

(defn- schedule-1
  "backoff-delay-ms over attempts 1..7."
  [opts]
  (mapv #(a/backoff-delay-ms % opts) one-based))

(defn- ref-pods
  "hive-ingestor.runtime.pods/backoff-ms."
  [base-ms n]
  (* base-ms (bit-shift-left 1 (dec n))))

(defn- ref-ocr
  "hive-ingestor.extraction.ocr.retry/backoff-ms."
  [{:keys [backoff-ms max-backoff-ms]} attempt]
  (min (long max-backoff-ms)
       (* (long backoff-ms) (bit-shift-left 1 (min 30 (dec (long attempt)))))))

(defn- ref-rate-limit
  "hive-ingestor.synthesis.llm/rate-limit-backoff-ms (base 2000, max 60000)."
  [attempt]
  (min 60000 (* 2000 (bit-shift-left 1 (max 0 (dec attempt))))))

(defn- ref-linear
  "hive-ingestor.synthesis.llm/linear-backoff-ms."
  [attempt]
  (* 1000 attempt))

(deftest reproduces-hive-ingestor-pods-backoff-ms
  (is (= (mapv #(ref-pods 500 %) one-based)
         (schedule-1 {:base-ms 500 :factor 2 :first-attempt 1}))))

(deftest reproduces-hive-ingestor-ocr-retry-backoff-ms
  (let [policy {:backoff-ms 2000 :max-backoff-ms 30000}]
    (is (= [2000 4000 8000 16000 30000 30000 30000] (mapv #(ref-ocr policy %) one-based)))
    (is (= (mapv #(ref-ocr policy %) one-based)
           (schedule-1 {:base-ms 2000 :factor 2 :max-ms 30000 :first-attempt 1})))))

(deftest reproduces-hive-ingestor-rate-limit-backoff-ms
  (is (= (mapv ref-rate-limit (range 0 8))
         (mapv #(a/backoff-delay-ms % {:base-ms 2000 :factor 2 :max-ms 60000
                                       :first-attempt 1})
               (range 0 8)))
      "attempt 0 gets the base too, as (max 0 (dec attempt)) does"))

(deftest reproduces-hive-ingestor-jev-table
  (testing "the [1000 2000 4000] table, three waits then no more retries;
            the (rand-int 250) the copy adds is jitter in ms, not a share"
    (is (= [1000 2000 4000] (mapv #(a/backoff-delay-ms % {:table [1000 2000 4000]
                                                           :first-attempt 1})
                                  [1 2 3])))))

(deftest a-linear-schedule-is-a-table-not-a-factor
  (testing "hive-ingestor.synthesis.llm/linear-backoff-ms grows by addition,
            which no :factor expresses; an explicit table of its first
            :max values reproduces it"
    (let [table (mapv ref-linear (range 1 6))]
      (is (= table (mapv #(a/backoff-delay-ms % {:table table :first-attempt 1})
                         (range 1 6)))))))

(deftest feeds-retry-on
  (testing "retry-on's :backoff-ms (1-based attempt) takes the schedule as a 1-arg fn"
    (let [waits (atom [])
          sched #(a/backoff-delay-ms % {:base-ms 1 :factor 2 :max-ms 3 :first-attempt 1})
          res   (a/retry-on (constantly (r/err :boom))
                            {:max 5 :backoff-ms #(let [ms (sched %)]
                                                   (swap! waits conj ms)
                                                   ms)})]
      (is (r/err? res))
      (is (= [1 2 3 3] @waits)))))

(deftest huge-attempts-saturate-instead-of-throwing
  (is (= 9007199254740992 (a/backoff-delay-ms 100000 {:base-ms 1 :factor 2})))
  (is (= 5000 (a/backoff-delay-ms 100000 {:base-ms 250 :factor 2 :max-ms 5000})))
  (is (= 0 (a/backoff-delay-ms 100000 {:base-ms 0 :factor 2 :jitter 1 :rand-fn (constantly 0.5)}))))

;; =============================================================================
;; Properties
;; =============================================================================

(def ^:private gen-opts
  "Exponential-mode options, jitter off."
  (gen/hash-map :base-ms (gen/choose 0 100000)
                :factor (gen/double* {:min 1.0 :max 4.0 :NaN? false :infinite? false})
                :max-ms (gen/choose 0 10000000)
                :first-attempt (gen/elements [0 1])))

(def ^:private gen-draw
  (gen/double* {:min 0.0 :max 0.999999 :NaN? false :infinite? false}))

(def ^:private gen-attempt (gen/choose -3 300))

(defspec never-negative 200
  (prop/for-all [opts gen-opts attempt gen-attempt
                 jitter (gen/double* {:min 0.0 :max 1.0 :NaN? false :infinite? false})
                 draw gen-draw
                 capped? gen/boolean]
    (let [opts (cond-> (assoc opts :jitter jitter :rand-fn (constantly draw))
                 (not capped?) (dissoc :max-ms))]
      (<= 0 (a/backoff-delay-ms attempt opts)))))

(defspec never-above-the-cap-without-jitter 200
  (prop/for-all [opts gen-opts attempt gen-attempt]
    (<= (a/backoff-delay-ms attempt opts) (:max-ms opts))))

(defspec jitter-stays-within-its-share-of-the-cap 200
  (prop/for-all [opts gen-opts attempt gen-attempt
                 jitter (gen/double* {:min 0.0 :max 1.0 :NaN? false :infinite? false})
                 draw gen-draw]
    (let [plain    (a/backoff-delay-ms attempt opts)
          jittered (a/backoff-delay-ms attempt (assoc opts :jitter jitter
                                                      :rand-fn (constantly draw)))]
      (and (<= plain jittered)
           (<= jittered (* (:max-ms opts) (+ 1.0 jitter)))))))

(defspec non-decreasing-without-jitter 200
  (prop/for-all [opts gen-opts attempt gen-attempt capped? gen/boolean]
    (let [opts (cond-> opts (not capped?) (dissoc :max-ms))]
      (<= (a/backoff-delay-ms attempt opts)
          (a/backoff-delay-ms (inc attempt) opts)))))

(defspec table-mode-is-bounded-and-non-decreasing 200
  (prop/for-all [table (gen/fmap (comp vec sort) (gen/vector (gen/choose 0 100000) 0 6))
                 first-attempt (gen/elements [0 1])
                 attempt gen-attempt]
    (let [opts {:table table :first-attempt first-attempt}
          d    (a/backoff-delay-ms attempt opts)]
      (and (<= 0 d (if (seq table) (peek table) 0))
           (<= d (a/backoff-delay-ms (inc attempt) opts))))))
