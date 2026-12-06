(ns hive-dsl.threads
  "Daemon thread factories, schedulers and executors.

   Every thread made here is a daemon. By default it is named `<name>-<n>`
   with a counter that starts at 1 per factory; with `:counter? false` it
   carries the bare `<name>`. It optionally reports an escaping throwable to
   an uncaught-exception handler.

   JVM only, like hive-dsl.lifecycle and hive-dsl.gate."
  (:import [java.util.concurrent Executors ExecutorService
            ScheduledExecutorService ThreadFactory]
           [java.util.concurrent.atomic AtomicLong]))

(defn ^{:malli/schema '[:=> [:cat [:map
                                   [:name [:and :string [:re #"\S"]]]
                                   [:counter? {:optional true} :boolean]
                                   [:uncaught-handler {:optional true}
                                    [:maybe [:=> [:cat :any :any] :any]]]]]
                        [:fn (fn [x] (contains? (set (map str (supers (class x)))) "interface java.util.concurrent.ThreadFactory"))]]}
  daemon-thread-factory
  "A ThreadFactory whose threads are daemon and named `<name>-<n>`, or the bare
   `<name>` when `:counter?` is false.

   Options:
     :name              thread-name prefix, non-blank (required)
     :counter?          number the threads `<name>-<n>` (default true); false
                        gives every thread the bare name
     :uncaught-handler  (fn [thread throwable]) called when a throwable escapes
                        a thread of this factory (default: the JVM's)"
  ^ThreadFactory [{:keys [name uncaught-handler counter?] :or {counter? true}}]
  (let [counter (AtomicLong. 0)]
    (reify ThreadFactory
      (newThread [_ runnable]
        (let [tname (if counter? (str name "-" (.incrementAndGet counter)) (str name))
              t     (Thread. ^Runnable runnable ^String tname)]
          (.setDaemon t true)
          (when uncaught-handler
            (.setUncaughtExceptionHandler
             t
             (reify Thread$UncaughtExceptionHandler
               (uncaughtException [_ th e] (uncaught-handler th e)))))
          t)))))

(defn ^{:malli/schema '[:=> [:cat [:map
                                   [:name [:and :string [:re #"\S"]]]
                                   [:pool-size {:optional true} pos-int?]
                                   [:counter? {:optional true} :boolean]
                                   [:uncaught-handler {:optional true}
                                    [:maybe [:=> [:cat :any :any] :any]]]]]
                        [:fn (fn [x] (contains? (set (map str (supers (class x)))) "interface java.util.concurrent.ScheduledExecutorService"))]]}
  daemon-scheduler
  "A ScheduledExecutorService whose threads are daemon and named `<name>-<n>`
   (bare `<name>` when `:counter?` is false).

   Pool size 1 is what `Executors/newSingleThreadScheduledExecutor` returns,
   larger sizes `Executors/newScheduledThreadPool`.

   Options:
     :name              thread-name prefix, non-blank (required)
     :pool-size         number of threads (default 1)
     :counter?          see `daemon-thread-factory`
     :uncaught-handler  see `daemon-thread-factory`"
  ^ScheduledExecutorService [{:keys [pool-size] :or {pool-size 1} :as opts}]
  (let [factory (daemon-thread-factory opts)]
    (if (== 1 pool-size)
      (Executors/newSingleThreadScheduledExecutor factory)
      (Executors/newScheduledThreadPool (int pool-size) factory))))

(defn ^{:malli/schema '[:=> [:cat [:map
                                   [:name [:and :string [:re #"\S"]]]
                                   [:counter? {:optional true} :boolean]
                                   [:uncaught-handler {:optional true}
                                    [:maybe [:=> [:cat :any :any] :any]]]]]
                        [:fn (fn [x] (contains? (set (map str (supers (class x)))) "interface java.util.concurrent.ExecutorService"))]]}
  daemon-executor
  "An unbounded cached-thread ExecutorService whose threads are daemon and
   named `<name>-<n>` (bare `<name>` when `:counter?` is false).

   Options:
     :name              thread-name prefix, non-blank (required)
     :counter?          see `daemon-thread-factory`
     :uncaught-handler  see `daemon-thread-factory`"
  ^ExecutorService [opts]
  (Executors/newCachedThreadPool (daemon-thread-factory opts)))
