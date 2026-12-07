(ns hive-dsl.bounded-atom-harden-test
  "A raw entry without :created-at, and one bad atom in the sweep registry.

   bounded-swap! and bounded-reset! take raw entries from the caller, so an
   entry without :created-at can reach the map. Every TTL scan (expired?,
   evict-expired, cache-next-expiry) must treat it as expired and evict it,
   never throw: one such entry must not poison writes of unrelated keys.

   sweep-all! must sweep every registered atom even when one of them fails,
   and report the one that failed."
  (:require [clojure.test :refer [deftest testing is use-fixtures]]
            [hive-dsl.bounded-atom :as ba]))

(defn- clear-registry [f]
  (ba/stop-sweep-scheduler!)
  (reset! @#'ba/sweepable-registry {})
  (f)
  (ba/stop-sweep-scheduler!)
  (reset! @#'ba/sweepable-registry {}))

(use-fixtures :each clear-registry)

(def ^:private bad-entry
  "An entry with no :created-at (and no :data), the shape the old bget race
   wrote back."
  {:last-accessed 1})

(defn- ttl-atom []
  (ba/bounded-atom {:max-entries 10 :ttl-ms 60000}))

(defn- attempt
  "Run f; answer its value, or the exception it threw."
  [f]
  (try (f) (catch Exception e e)))

;; =============================================================================
;; F1: an entry without :created-at is expired, never an exception
;; =============================================================================

(deftest bput-of-an-unrelated-key-evicts-an-entry-without-created-at-test
  (testing "the TTL scan on bput! evicts the bad entry instead of throwing"
    (let [b (ttl-atom)]
      (reset! (:atom b) {"ling" bad-entry})
      (let [res (attempt #(ba/bput! b "other" :v))]
        (is (map? res) (str "bput! threw: " res))
        (is (= #{"other"} (set (keys @(:atom b)))))
        (is (= :v (ba/bget b "other")))
        (when (map? res)
          (is (= 1 (:evicted-count res)))
          (is (= :ttl (:eviction-reason res))))))))

(deftest bounded-swap-of-a-raw-entry-without-created-at-test
  (testing "a raw entry handed to bounded-swap! is evicted on the scan, no throw"
    (let [b (ttl-atom)
          res (attempt #(ba/bounded-swap! b assoc "ling" bad-entry))]
      (is (map? res) (str "bounded-swap! threw: " res))
      (is (= {} @(:atom b))))))

(deftest bounded-reset-with-an-entry-without-created-at-test
  (testing "bounded-reset! evicts the bad entry and keeps the good one"
    (let [b    (ttl-atom)
          now  (System/currentTimeMillis)
          good {:data :ok :created-at now :last-accessed now}
          res  (attempt #(ba/bounded-reset! b {"ling" bad-entry "good" good}))]
      (is (map? res) (str "bounded-reset! threw: " res))
      (is (= #{"good"} (set (keys @(:atom b)))))
      (when (map? res)
        (is (= 1 (:evicted-count res)))))))

(deftest sweep-evicts-an-entry-without-created-at-test
  (testing "sweep! counts the bad entry as expired"
    (let [b (ttl-atom)]
      (reset! (:atom b) {"ling" bad-entry})
      (let [res (attempt #(ba/sweep! b :t))]
        (is (map? res) (str "sweep! threw: " res))
        (is (= {} @(:atom b)))
        (when (map? res)
          (is (= 1 (:evicted-count res)))
          (is (= 0 (:remaining res))))))))

(deftest bget-of-an-entry-without-created-at-test
  (testing "bget answers nil for the bad entry and removes it"
    (let [b (ttl-atom)]
      (reset! (:atom b) {"ling" bad-entry})
      (let [res (attempt #(ba/bget b "ling"))]
        (is (nil? res) (str "bget answered: " res))
        (is (= {} @(:atom b)))))))

(deftest no-ttl-leaves-an-entry-without-created-at-alone-test
  (testing "without a TTL nothing expires; writes still do not throw"
    (let [b (ba/bounded-atom {:max-entries 10})]
      (reset! (:atom b) {"ling" bad-entry})
      (let [res (attempt #(ba/bput! b "other" :v))]
        (is (map? res) (str "bput! threw: " res))
        (is (= #{"ling" "other"} (set (keys @(:atom b)))))))))

;; =============================================================================
;; F2: sweep-all! goes on past an atom that fails
;; =============================================================================

(defn- expired-store []
  (let [b     (ttl-atom)
        stale (- (System/currentTimeMillis) 120000)]
    (reset! (:atom b) {"old" {:data :old :created-at stale :last-accessed stale}})
    b))

(deftest sweep-all-sweeps-every-atom-past-a-failing-one-test
  (testing "one atom that throws does not stop the sweep of the others"
    (let [a   (expired-store)
          c   (expired-store)
          bad {:atom (atom :not-a-map) :name "bad" :opts {:ttl-ms 60000}}]
      (ba/register-sweepable! a :a)
      (ba/register-sweepable! bad :bad)
      (ba/register-sweepable! c :c)
      (let [res (attempt ba/sweep-all!)]
        (is (vector? res) (str "sweep-all! threw: " res))
        (is (= {} @(:atom a)) "atom :a was swept")
        (is (= {} @(:atom c)) "atom :c was swept")
        (when (vector? res)
          (let [by-name (into {} (map (juxt :name identity)) res)]
            (is (= #{:a :bad :c} (set (keys by-name))) "one row per registered atom")
            (is (= 1 (:evicted-count (by-name :a))))
            (is (= 1 (:evicted-count (by-name :c))))
            (is (nil? (:error (by-name :a))))
            (is (some? (:error (by-name :bad))) "the failing atom is reported")
            (is (= 0 (:evicted-count (by-name :bad))))))))))
