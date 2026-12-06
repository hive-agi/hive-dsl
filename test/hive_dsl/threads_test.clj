(ns hive-dsl.threads-test
  (:require [clojure.test :refer [deftest is testing]]
            [clojure.test.check.clojure-test :refer [defspec]]
            [clojure.test.check.generators :as gen]
            [clojure.test.check.properties :as prop]
            [malli.instrument :as mi]
            [hive-dsl.threads :as threads])
  (:import [java.util.concurrent Callable CountDownLatch ExecutorService Future
            ScheduledExecutorService ScheduledThreadPoolExecutor ThreadFactory
            TimeUnit]))

(def ^:private gen-prefix
  (gen/fmap #(apply str "t-" %) (gen/vector gen/char-alphanumeric 1 12)))

(defn- spawn-all
  "n threads from factory, each started with a no-op and joined."
  [^ThreadFactory factory n]
  (mapv (fn [_]
          (let [t (.newThread factory (fn []))]
            (.start t)
            (.join t 2000)
            t))
        (range n)))

(defn- thread-info
  "[name daemon?] of the thread this runs on."
  []
  (let [t (Thread/currentThread)]
    [(.getName t) (.isDaemon t)]))

(defspec factory-threads-are-daemon-named-and-counted 50
  (prop/for-all [prefix gen-prefix
                 n      (gen/choose 1 8)]
    (let [ts (spawn-all (threads/daemon-thread-factory {:name prefix}) n)]
      (and (every? #(.isDaemon ^Thread %) ts)
           (= (mapv #(str prefix "-" %) (range 1 (inc n)))
              (mapv #(.getName ^Thread %) ts))))))

(defspec two-factories-count-independently 25
  (prop/for-all [a gen-prefix
                 b gen-prefix]
    (let [ta (spawn-all (threads/daemon-thread-factory {:name a}) 3)
          tb (spawn-all (threads/daemon-thread-factory {:name b}) 2)]
      (and (= (str a "-3") (.getName ^Thread (peek ta)))
           (= (str b "-2") (.getName ^Thread (peek tb)))))))

(deftest uncaught-handler-is-called-test
  (testing "a throwable escaping the thread body reaches the handler with thread and throwable"
    (let [seen    (promise)
          boom    (ex-info "boom" {})
          factory (threads/daemon-thread-factory
                   {:name "uh"
                    :uncaught-handler (fn [t e] (deliver seen [(.getName ^Thread t) e]))})
          t       (.newThread factory (fn [] (throw boom)))]
      (.start t)
      (let [[tname e] (deref seen 2000 [:timeout nil])]
        (is (= "uh-1" tname))
        (is (identical? boom e))))))

(deftest without-handler-the-jvm-default-applies-test
  (testing "no :uncaught-handler leaves the thread's own handler unset"
    (let [t (.newThread (threads/daemon-thread-factory {:name "plain"}) (fn []))]
      (is (identical? (.getThreadGroup ^Thread t)
                      (.getUncaughtExceptionHandler ^Thread t))))))

(deftest scheduler-runs-on-one-daemon-thread-test
  (let [^ScheduledExecutorService s (threads/daemon-scheduler {:name "sched"})]
    (try
      (let [a (.get (.schedule s ^Callable thread-info 1 TimeUnit/MILLISECONDS) 2 TimeUnit/SECONDS)
            b (.get (.schedule s ^Callable thread-info 1 TimeUnit/MILLISECONDS) 2 TimeUnit/SECONDS)]
        (is (= ["sched-1" true] a))
        (is (= a b) "one thread serves every task"))
      (finally (.shutdownNow s)))))

(deftest scheduler-pool-size-test
  (let [^ScheduledExecutorService s (threads/daemon-scheduler {:name "multi" :pool-size 3})
        gate (CountDownLatch. 3)]
    (try
      (let [task  (fn []
                    (.countDown gate)
                    (.await gate 2 TimeUnit/SECONDS)
                    (.getName (Thread/currentThread)))
            futs  (mapv (fn [_] (.schedule s ^Callable task 0 TimeUnit/MILLISECONDS)) (range 3))
            names (set (map #(.get ^Future % 3 TimeUnit/SECONDS) futs))]
        (is (= #{"multi-1" "multi-2" "multi-3"} names)))
      (finally (.shutdownNow s)))))

(deftest executor-threads-are-daemon-and-named-test
  (let [^ExecutorService ex (threads/daemon-executor {:name "exec"})]
    (try
      (let [[n d] (.get (.submit ex ^Callable thread-info) 2 TimeUnit/SECONDS)]
        (is (= "exec-1" n))
        (is d))
      (finally (.shutdownNow ex)))))

(deftest executor-uncaught-handler-test
  (let [seen (promise)
        ^ExecutorService ex (threads/daemon-executor
                             {:name "exh" :uncaught-handler (fn [_ e] (deliver seen e))})]
    (try
      (.execute ex ^Runnable (fn [] (throw (IllegalStateException. "x"))))
      (is (instance? IllegalStateException (deref seen 2000 nil)))
      (finally (.shutdownNow ex)))))

(deftest factory-exact-name-mode-test
  (testing ":counter? false gives every thread the bare name"
    (let [ts (spawn-all (threads/daemon-thread-factory {:name "bare" :counter? false}) 3)]
      (is (= ["bare" "bare" "bare"] (mapv #(.getName ^Thread %) ts)))
      (is (every? #(.isDaemon ^Thread %) ts))))
  (testing "the default stays counted"
    (let [ts (spawn-all (threads/daemon-thread-factory {:name "cnt"}) 2)]
      (is (= ["cnt-1" "cnt-2"] (mapv #(.getName ^Thread %) ts))))))

(deftest scheduler-exact-name-mode-test
  (let [^ScheduledExecutorService s (threads/daemon-scheduler {:name "sbare" :counter? false})]
    (try
      (is (= ["sbare" true]
             (.get (.schedule s ^Callable thread-info 1 TimeUnit/MILLISECONDS) 2 TimeUnit/SECONDS)))
      (finally (.shutdownNow s))))
  (let [^ScheduledExecutorService s (threads/daemon-scheduler
                                     {:name "mbare" :pool-size 3 :counter? false})
        gate (CountDownLatch. 3)]
    (try
      (let [task  (fn []
                    (.countDown gate)
                    (.await gate 2 TimeUnit/SECONDS)
                    (.getName (Thread/currentThread)))
            futs  (mapv (fn [_] (.schedule s ^Callable task 0 TimeUnit/MILLISECONDS)) (range 3))
            names (set (map #(.get ^Future % 3 TimeUnit/SECONDS) futs))]
        (is (= #{"mbare"} names)))
      (finally (.shutdownNow s)))))

(deftest executor-exact-name-mode-test
  (let [^ExecutorService ex (threads/daemon-executor {:name "ebare" :counter? false})]
    (try
      (is (= ["ebare" true] (.get (.submit ex ^Callable thread-info) 2 TimeUnit/SECONDS)))
      (finally (.shutdownNow ex)))))

(deftest scheduler-pool-size-one-is-single-thread-wrapper-test
  (let [one (threads/daemon-scheduler {:name "one"})
        two (threads/daemon-scheduler {:name "two" :pool-size 2})]
    (try
      (is (not (instance? ScheduledThreadPoolExecutor one))
          "size 1 is what newSingleThreadScheduledExecutor returns")
      (is (instance? ScheduledThreadPoolExecutor two))
      (finally
        (.shutdownNow ^ScheduledExecutorService one)
        (.shutdownNow ^ScheduledExecutorService two)))))

(defn- with-instrumented [f]
  (mi/collect! {:ns ['hive-dsl.threads]})
  (mi/instrument! {:filters [(mi/-filter-ns 'hive-dsl.threads)]})
  (try (f) (finally (mi/unstrument! {:filters [(mi/-filter-ns 'hive-dsl.threads)]}))))

(deftest blank-name-is-refused-test
  (with-instrumented
    (fn []
      (doseq [blank ["" "  "]]
        (testing (pr-str blank)
          (is (thrown? clojure.lang.ExceptionInfo
                       (threads/daemon-thread-factory {:name blank})))
          (is (thrown? clojure.lang.ExceptionInfo
                       (threads/daemon-scheduler {:name blank})))
          (is (thrown? clojure.lang.ExceptionInfo
                       (threads/daemon-executor {:name blank})))))
      (testing "a non-blank name is accepted"
        (is (some? (threads/daemon-thread-factory {:name "ok"})))))))
