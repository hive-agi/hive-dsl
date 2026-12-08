(ns hive-dsl.bounded-atom-harden-test
  "A raw entry without :created-at, and one bad atom in the sweep registry.

   bounded-swap! and bounded-reset! take raw entries from the caller, so an
   entry without :created-at can reach the map. Every TTL scan (expired?,
   evict-expired, cache-next-expiry) must treat it as expired and evict it,
   never throw: one such entry must not poison writes of unrelated keys.

   sweep-all! must sweep every registered atom even when one of them fails,
   and report the one that failed.

   Also pinned here: a non-finite :created-at (N1), the :error key in the
   sweep-all! contract (N2), a Throwable that is not an Exception in a sweep
   or in the scheduler task (N3), the warm-cache case of bounded-swap! (N4),
   :on-evict on bget's expiry path, and two old no-TTL crashes on malformed
   entries."
  (:require [clojure.test :refer [deftest testing is use-fixtures]]
            [hive-dsl.bounded-atom :as ba]
            [malli.core :as m])
  (:import [java.util.concurrent CountDownLatch TimeUnit]))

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
  (testing "COLD :next-expiry cache: the write scans, so the bad entry is evicted at once"
    ;; A fresh atom has no cached :next-expiry, so ttl-scan-due? is true and
    ;; this very write runs the TTL scan. The warm-cache case is the next test.
    (let [b (ttl-atom)
          res (attempt #(ba/bounded-swap! b assoc "ling" bad-entry))]
      (is (map? res) (str "bounded-swap! threw: " res))
      (is (= {} @(:atom b))))))

(deftest bounded-swap-of-a-raw-entry-on-a-warm-cache-test
  (testing "WARM :next-expiry cache: the write skips the scan; bget removes the entry and fires :on-evict"
    (let [events (atom [])
          b      (ba/bounded-atom {:max-entries 10 :ttl-ms 60000
                                   :on-evict #(swap! events conj %)})]
      (ba/bput! b "a" :v)                       ; scans once and warms the cache
      (let [res (ba/bounded-swap! b assoc "ling" {:data :mine})]
        (is (= 0 (:evicted-count res)) "no scan ran: the write does not evict the entry")
        (is (= 2 (ba/bcount b)) "the entry stays until bget or the sweep"))
      (is (nil? (ba/bget b "ling")) "bget treats the entry without :created-at as expired")
      (is (= #{"a"} (set (keys @(:atom b)))))
      (is (= [{:name nil :evicted-count 1 :reason :ttl :entries 1}] @events)
          "the bget expiry path fires :on-evict, so the lost write is visible"))))

;; =============================================================================
;; N1: a non-finite :created-at (NaN, +Infinity) is expired, like a missing one
;; =============================================================================

(def ^:private non-finite-values [##NaN ##Inf])

(deftest bput-evicts-an-entry-with-a-non-finite-created-at-test
  (doseq [t non-finite-values]
    (testing (str ":created-at " t)
      (let [b (ttl-atom)]
        (reset! (:atom b) {"ling" {:data :x :created-at t :last-accessed 1}})
        (let [res (attempt #(ba/bput! b "other" :v))]
          (is (map? res) (str "bput! threw: " res))
          (is (= #{"other"} (set (keys @(:atom b))))))))))

(deftest bget-of-an-entry-with-a-non-finite-created-at-test
  (doseq [t non-finite-values]
    (testing (str ":created-at " t)
      (let [b (ttl-atom)]
        (reset! (:atom b) {"ling" {:data :x :created-at t :last-accessed 1}})
        (is (nil? (attempt #(ba/bget b "ling"))))
        (is (= {} @(:atom b)))))))

(deftest a-nan-entry-does-not-keep-the-expiry-cache-due-test
  (testing "after the scan the cached :next-expiry is in the future, so later writes skip the scan"
    (let [b    (ttl-atom)
          now  (System/currentTimeMillis)
          good {:data :ok :created-at now :last-accessed now}]
      (ba/bounded-reset! b {"nan" {:data :x :created-at ##NaN :last-accessed now}
                            "good" good})
      (is (= #{"good"} (set (keys @(:atom b)))))
      (is (> (:next-expiry (meta @(:atom b))) (System/currentTimeMillis))
          "a NaN :created-at read as 0 would leave the cache due forever"))))

;; =============================================================================
;; Older crashes on malformed entries in an atom WITHOUT a TTL
;; =============================================================================

(deftest no-ttl-bget-of-an-entry-that-is-not-a-map-test
  (testing "bget answers nil and leaves the entry alone (nothing expires without a TTL)"
    (let [b (ba/bounded-atom {:max-entries 10})]
      (reset! (:atom b) {"ling" "junk"})
      (let [res (attempt #(ba/bget b "ling"))]
        (is (nil? res) (str "bget answered: " res))
        (is (= {"ling" "junk"} @(:atom b)))))))

(deftest no-ttl-capacity-eviction-with-a-non-numeric-timestamp-test
  (doseq [[policy k] [[:fifo :created-at] [:lru :last-accessed]]]
    (testing (str policy " over capacity sorts an unknown " k " as the oldest")
      (let [b (ba/bounded-atom {:max-entries 2 :eviction-policy policy})]
        (reset! (:atom b) {"bad" {:data :x k "yesterday"}})
        (ba/bput! b "a" 1)
        (let [res (attempt #(ba/bput! b "b" 2))]
          (is (map? res) (str "bput! threw: " res))
          (is (= #{"a" "b"} (set (keys @(:atom b))))))))))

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

;; =============================================================================
;; N2: the sweep-all! contract declares the :error key of a failed row
;; =============================================================================

(defn- sweep-all-row-schema []
  (let [[_ _ [_ row]] (:malli/schema (meta #'ba/sweep-all!))]
    (m/schema row)))

(deftest sweep-all-contract-declares-the-error-key-test
  (let [row {:name :bad :evicted-count 0 :remaining 0 :duration-ms 0.0}]
    (is (m/validate (sweep-all-row-schema) (assoc row :error "java.lang.Error: x")))
    (is (not (m/validate (sweep-all-row-schema) (assoc row :error 42)))
        ":error is declared as an optional string, not left to the open map")))

;; =============================================================================
;; N3: a Throwable that is not an Exception
;; =============================================================================

(deftest sweep-all-reports-an-error-that-is-not-an-exception-test
  (testing "an Error from one atom's sweep becomes its :error row; the next atom is still swept"
    (let [boom (ba/bounded-atom {:max-entries 10 :ttl-ms 60000
                                 :on-sweep (fn [_] (throw (AssertionError. "boom")))})
          c    (expired-store)]
      (ba/register-sweepable! boom :boom)
      (ba/register-sweepable! c :c)
      (let [res (try (ba/sweep-all!) (catch Throwable t t))]
        (is (vector? res) (str "sweep-all! threw: " res))
        (is (= {} @(:atom c)) "atom :c was swept")
        (when (vector? res)
          (is (= "java.lang.AssertionError: boom"
                 (:error (some #(when (= :boom (:name %)) %) res)))))))))

(deftest scheduler-survives-an-error-and-reports-it-test
  (testing "an Error escaping a tick neither cancels the later ticks nor goes unreported"
    (let [ticks (CountDownLatch. 3)]
      (ba/start-sweep-scheduler!
       {:interval-ms 20
        :on-sweep-complete (fn [_]
                             (.countDown ticks)
                             (throw (AssertionError. "callback boom")))})
      (try
        (is (.await ticks 10 TimeUnit/SECONDS)
            "three ticks ran: the first Error did not cancel the schedule")
        (let [status (ba/sweep-scheduler-status)]
          (is (:running? status))
          (is (= "java.lang.AssertionError: callback boom"
                 (get-in status [:last-error :error])))
          (is (inst? (get-in status [:last-error :at]))))
        (finally
          (ba/stop-sweep-scheduler!))))))
