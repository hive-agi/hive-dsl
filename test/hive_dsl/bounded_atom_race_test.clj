(ns hive-dsl.bounded-atom-race-test
  "Deterministic interleavings of bget against a concurrent writer.

   bget reads the entry map, decides (expired? or not), then writes back with
   a second swap!. A writer that lands between that read and that swap acts on
   a map bget no longer sees. Each test parks the reader thread inside
   expired? (which runs exactly in that window), runs the writer on the test
   thread, then releases the reader. Latches only, no sleeps: the order is
   forced, never hoped for."
  (:require [clojure.test :refer [deftest testing is]]
            [hive-dsl.bounded-atom :as ba])
  (:import [java.util.concurrent CountDownLatch TimeUnit]))

(def ^:private wait-s 10)

(defn- await! [^CountDownLatch latch what]
  (when-not (.await latch wait-s TimeUnit/SECONDS)
    (throw (ex-info (str "interleaving latch timed out: " what) {:latch what}))))

(defn- bget-around-writer
  "Run (ba/bget b k) on a reader thread, park it after it has read the map
   (inside expired?), run (writer!) on this thread, release the reader and
   return what bget returned (or the exception it threw)."
  [b k writer!]
  (let [reader-read  (CountDownLatch. 1)
        writer-wrote (CountDownLatch. 1)
        expired?     @#'ba/expired?
        parked       (fn [entry ttl-ms]
                       (.countDown reader-read)
                       (await! writer-wrote "writer-wrote")
                       (expired? entry ttl-ms))]
    (with-redefs-fn {#'ba/expired? parked}
      (fn []
        (let [reader (future (try (ba/bget b k) (catch Throwable t t)))]
          (await! reader-read "reader-read")
          (writer!)
          (.countDown writer-wrote)
          (deref reader (* 1000 wait-s) ::reader-timed-out))))))

(deftest bget-does-not-resurrect-a-key-removed-after-its-read-test
  (testing "a dissoc landing between bget's read and its touch stays removed"
    (let [b (ba/bounded-atom {:max-entries 10 :ttl-ms 60000})]
      (ba/bput! b "ling" :loop)
      (let [got (bget-around-writer b "ling"
                                    #(ba/bounded-swap! b dissoc "ling"))]
        (is (= :loop got)
            "bget answers the value it read before the removal")
        (is (= {} @(:atom b))
            "the removed key is not written back as a bare {:last-accessed T}")
        (is (nil? (ba/bget b "ling"))
            "a later bget of the removed key answers nil, it does not throw")))))

(deftest bget-expiry-does-not-delete-a-fresh-write-test
  (testing "an expired read does not dissoc an entry rewritten after that read"
    (let [b     (ba/bounded-atom {:max-entries 10 :ttl-ms 60000})
          stale (- (System/currentTimeMillis) 120000)]
      (reset! (:atom b) {"ling" {:data :old :created-at stale :last-accessed stale}})
      (let [got (bget-around-writer b "ling"
                                    #(ba/bput! b "ling" :fresh))]
        (is (nil? got) "bget answers nil for the expired entry it read")
        (is (= :fresh (ba/bget b "ling"))
            "the entry written after bget's read survives bget's expiry")))))
