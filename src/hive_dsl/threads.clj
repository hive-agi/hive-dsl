(ns hive-dsl.threads
  "Daemon thread factories, schedulers and executors.

   Every thread made here is a daemon, is named `<name>-<n>` with a counter
   that starts at 1 per factory, and optionally reports an escaping throwable
   to an uncaught-exception handler.

   JVM only, like hive-dsl.lifecycle and hive-dsl.gate."
  (:import [java.util.concurrent Executors ExecutorService
            ScheduledExecutorService ThreadFactory]))

(defn ^{:malli/schema '[:=> [:cat [:map
                                   [:name :string]
                                   [:uncaught-handler {:optional true} [:maybe ifn?]]]]
                        :some]}
  daemon-thread-factory
  "A ThreadFactory whose threads are daemon and named `<name>-<n>`.

   Options:
     :name              thread-name prefix (required)
     :uncaught-handler  (fn [thread throwable]) called when a throwable escapes
                        a thread of this factory (default: the JVM's)"
  ^ThreadFactory [{:keys [name uncaught-handler]}]
  (let [counter (atom 0)]
    (reify ThreadFactory
      (newThread [_ runnable]
        (let [t (Thread. ^Runnable runnable ^String (str name "-" (swap! counter inc)))]
          (.setDaemon t true)
          (when uncaught-handler
            (.setUncaughtExceptionHandler
             t
             (reify Thread$UncaughtExceptionHandler
               (uncaughtException [_ th e] (uncaught-handler th e)))))
          t)))))

(defn ^{:malli/schema '[:=> [:cat [:map
                                   [:name :string]
                                   [:pool-size {:optional true} pos-int?]
                                   [:uncaught-handler {:optional true} [:maybe ifn?]]]]
                        :some]}
  daemon-scheduler
  "A ScheduledExecutorService whose threads are daemon and named `<name>-<n>`.

   Options:
     :name              thread-name prefix (required)
     :pool-size         number of threads (default 1)
     :uncaught-handler  see `daemon-thread-factory`"
  ^ScheduledExecutorService [{:keys [pool-size] :or {pool-size 1} :as opts}]
  (Executors/newScheduledThreadPool (int pool-size) (daemon-thread-factory opts)))

(defn ^{:malli/schema '[:=> [:cat [:map
                                   [:name :string]
                                   [:uncaught-handler {:optional true} [:maybe ifn?]]]]
                        :some]}
  daemon-executor
  "An unbounded cached-thread ExecutorService whose threads are daemon and
   named `<name>-<n>`.

   Options:
     :name              thread-name prefix (required)
     :uncaught-handler  see `daemon-thread-factory`"
  ^ExecutorService [opts]
  (Executors/newCachedThreadPool (daemon-thread-factory opts)))
