(ns hive-dsl.bounded-atom
  "Bounded atom primitive — size-limited, TTL-aware map atoms.

   Wraps a standard Clojure atom holding a map of entries, enforcing:
   - Maximum entry count (eviction on overflow)
   - TTL-based expiry (entries older than ttl-ms evicted on access)
   - Eviction policies: :lru (least recently accessed), :fifo (oldest created), :ttl (expired only)

   Each entry is stored as: key -> {:data X :created-at T :last-accessed T}

   Designed to replace unbounded defonce atoms that grow without limit,
   causing GC pressure and eventual OOM/death-spiral.

   Usage:
     (def my-store (bounded-atom {:max-entries 1000
                                  :ttl-ms 300000
                                  :eviction-policy :lru}))

     (bput! my-store :key-1 {:task \"X\"})
     (bget my-store :key-1)

   Global sweep:
     (register-sweepable! my-store :my-store)
     (sweep-all!)  ;; evicts expired entries from all registered atoms

   Auto-sweep scheduler:
     (start-sweep-scheduler! {:interval-ms 60000})  ;; sweep every 60s
     (sweep-scheduler-status)                        ;; check scheduler state
     (stop-sweep-scheduler!)                         ;; stop background sweep

   Observability hooks:
     :on-evict — (fn [{:keys [name evicted-count reason entries]}]) called after evictions
     :on-sweep — (fn [{:keys [name evicted-count remaining duration-ms]}]) called after sweep"
  (:import [java.util.concurrent ScheduledThreadPoolExecutor ThreadFactory TimeUnit]))

;; =============================================================================
;; Sweepable Registry — global registry for lifecycle sweep (gc-fix-4)
;; =============================================================================

(defonce ^:private sweepable-registry (atom {}))

(defn ^{:malli/schema '[:=> [:cat [:map [:atom :some]] :any] :nil]} register-sweepable!
  "Register a bounded atom in the global sweep registry.
   name-kw is a keyword identifier for diagnostics."
  [batom name-kw]
  (swap! sweepable-registry assoc name-kw batom)
  nil)

(defn ^{:malli/schema '[:=> [:cat :any] :nil]} unregister-sweepable!
  "Remove a bounded atom from the sweep registry."
  [name-kw]
  (swap! sweepable-registry dissoc name-kw)
  nil)

(defn ^{:malli/schema '[:=> [:cat] [:map-of :any [:map [:atom :some]]]]} registered-sweepables
  "Return the map of all registered sweepable bounded atoms."
  []
  @sweepable-registry)

;; =============================================================================
;; Entry helpers
;; =============================================================================

(defn- now-ms []
  (System/currentTimeMillis))

(defn- wrap-entry
  "Wrap a data value into a bounded-atom entry with timestamps."
  [data]
  (let [t (now-ms)]
    {:data data
     :created-at t
     :last-accessed t}))

(defn- touch-entry
  "Update the :last-accessed timestamp of an entry."
  [entry]
  (assoc entry :last-accessed (now-ms)))

(defn- finite-number?
  "True for a number that is not NaN or an infinity."
  [x]
  (and (number? x) (Double/isFinite (double x))))

(defn- expired-at?
  "True if entry has exceeded ttl-ms at time now. A :created-at that is not a
   finite number (nil, a string, NaN, an infinity; bounded-swap! and
   bounded-reset! take raw entries) means expired: its age is unknown, and
   arithmetic on it would throw (nil) or never expire it (NaN, Infinity)."
  [now entry ttl-ms]
  (let [created-at (:created-at entry)]
    (or (not (finite-number? created-at))
        (> (- now created-at) ttl-ms))))

(defn- expired?
  "True if entry has exceeded the TTL (see expired-at?)."
  [entry ttl-ms]
  (when ttl-ms
    (expired-at? (now-ms) entry ttl-ms)))

;; =============================================================================
;; Eviction logic
;; =============================================================================

(defn- evict-expired
  "Remove all entries that have exceeded TTL. Returns [new-map evicted-count]."
  [m ttl-ms]
  (if-not ttl-ms
    [m 0]
    (let [now (now-ms)
          expired-keys (into []
                             (comp (filter (fn [[_ entry]]
                                            (expired-at? now entry ttl-ms)))
                                   (map key))
                             m)
          n (count expired-keys)]
      (if (zero? n)
        [m 0]
        [(apply dissoc m expired-keys) n]))))

(defn- entry-time
  "Timestamp k of entry as a sort key; one that is not a finite number sorts
   as the oldest, so the capacity sort never compares a string with a number."
  [entry k]
  (let [t (get entry k)]
    (if (finite-number? t) t Long/MIN_VALUE)))

(defn- select-eviction-victims
  "Select n keys to evict according to policy (:lru by :last-accessed, :fifo
   by :created-at; :ttl never capacity-evicts). Returns vector of keys."
  [m n policy]
  (if-let [k ({:lru :last-accessed :fifo :created-at} policy)]
    (->> m (sort-by (fn [[_ entry]] (entry-time entry k))) (take n) (mapv key))
    []))

(defn- ttl-scan-due?
  "Cheap O(1) guard deciding whether the write path must run the full O(n)
   TTL scan (evict-expired). Returns false — keeping writes O(1) amortized —
   unless ttl-ms is set AND either:
     - the map is over capacity (we will traverse for the capacity sort
       anyway, so fold the TTL pass in), or
     - the cached earliest-expiry (:next-expiry on the map metadata) is cold
       (nil) or already due (now >= it), meaning some entry may have expired.
   TTL entries that slip past this guard are still reclaimed off the write
   path by bget (per-key, on read) and the periodic sweep!/sweep-all!."
  [m max-entries ttl-ms]
  (boolean
   (and ttl-ms
        (let [next-expiry (:next-expiry (meta m))]
          (or (> (count m) max-entries)
              (nil? next-expiry)
              (>= (now-ms) (long next-expiry)))))))

(defn- cache-next-expiry
  "Recompute and cache the earliest entry-expiry (created-at + ttl-ms) on the
   map's metadata under :next-expiry. O(n) — only invoked on the scan path, so
   it stays off the O(1) hot write path. The cached value is a lower bound on
   the true earliest expiry (inserts only add later-expiring entries, so it
   never needs lowering between scans); a cold/stale cache merely costs an
   extra scan, never a missed one. An entry without a finite :created-at
   (evict-expired removes it first) counts as created at 0, so the cache
   reads as due and the next write scans it out; it never throws."
  [m ttl-ms]
  (if (or (not ttl-ms) (empty? m))
    (vary-meta m dissoc :next-expiry)
    (let [earliest (reduce-kv (fn [acc _ entry]
                                (let [created-at (:created-at entry)]
                                  (min acc (if (finite-number? created-at) (long created-at) 0))))
                              Long/MAX_VALUE m)]
      (vary-meta m assoc :next-expiry (+ earliest (long ttl-ms))))))

(defn- enforce-capacity
  "Evict entries to bring map within max-entries. Returns [new-map evicted-count reason].
   Capacity is ALWAYS enforced (the over-count sort, guarded by actual overflow).
   The O(n) TTL scan is SKIPPED on the write path unless ttl-scan-due? says an
   entry may have expired — TTL expiry is otherwise reclaimed off the write path
   by bget (per-key, on read) and the periodic sweep. When the scan does run it
   also refreshes the cached :next-expiry so later writes can skip it again."
  [m {:keys [max-entries ttl-ms eviction-policy]}]
  (let [scan? (ttl-scan-due? m max-entries ttl-ms)
        [m0 ttl-evicted] (if scan? (evict-expired m ttl-ms) [m 0])
        m1 (if scan? (cache-next-expiry m0 ttl-ms) m0)
        over-count (- (count m1) max-entries)]
    (if (<= over-count 0)
      [m1 ttl-evicted (when (pos? ttl-evicted) :ttl)]
      (if (= eviction-policy :ttl)
        ;; :ttl policy does not capacity-evict — only TTL. Refuse if still over.
        [m1 ttl-evicted (when (pos? ttl-evicted) :ttl)]
        (let [victims (select-eviction-victims m1 over-count eviction-policy)
              m2 (apply dissoc m1 victims)
              cap-evicted (count victims)
              total (+ ttl-evicted cap-evicted)]
          [m2 total (if (pos? ttl-evicted)
                      :ttl+capacity
                      :capacity)])))))

;; =============================================================================
;; Callback helper
;; =============================================================================

(defn- fire-on-evict!
  "Fire the :on-evict callback if present and evictions occurred.
   Safe — catches and ignores callback exceptions to never break core ops."
  [batom evicted-count reason entries]
  (when (and (pos? evicted-count)
             (get-in batom [:opts :on-evict]))
    (try
      ((get-in batom [:opts :on-evict])
       {:name (:name batom)
        :evicted-count evicted-count
        :reason reason
        :entries entries})
      (catch Exception _
        ;; Never let observability callbacks break core operations
        nil))))

;; =============================================================================
;; Bounded Atom constructor
;; =============================================================================

(defn ^{:malli/schema '[:=> [:cat [:map
                                   [:max-entries pos-int?]
                                   [:ttl-ms {:optional true} [:maybe pos-int?]]
                                   [:eviction-policy {:optional true} [:enum :lru :fifo :ttl]]
                                   [:on-evict {:optional true} [:maybe ifn?]]
                                   [:on-sweep {:optional true} [:maybe ifn?]]
                                   [:name {:optional true} :any]]]
                        [:map [:atom :some] [:name :any]
                         [:opts [:map [:max-entries pos-int?] [:ttl-ms [:maybe pos-int?]]
                                 [:eviction-policy [:enum :lru :fifo :ttl]]]]]]}
  bounded-atom
  "Create a bounded atom — a map-valued atom with size and TTL limits.

   Options:
     :max-entries     — maximum number of entries (required)
     :ttl-ms          — time-to-live in milliseconds (nil = no TTL)
     :eviction-policy — :lru, :fifo, or :ttl (default :lru)
     :on-evict        — optional callback (fn [{:keys [name evicted-count reason entries]}])
                         called after evictions during bput!/bounded-swap!/bounded-reset!
     :on-sweep        — optional callback (fn [{:keys [name evicted-count remaining duration-ms]}])
                         called after sweep! completes
     :name            — optional string name for this atom (used in callbacks and metrics)

   Returns a map:
     {:atom     (atom {})         ;; the underlying atom
      :opts     {:max-entries N ...}  ;; config for enforcement
      :name     \"my-store\"}     ;; optional name for observability"
  [{:keys [max-entries ttl-ms eviction-policy on-evict on-sweep name]
    :or {eviction-policy :lru}
    :as #_{:clj-kondo/ignore [:unused-binding]} opts}]
  (assert (pos-int? max-entries) "max-entries must be a positive integer")
  (assert (#{:lru :fifo :ttl} eviction-policy)
          (str "eviction-policy must be :lru, :fifo, or :ttl — got " eviction-policy))
  (assert (or (nil? ttl-ms) (pos-int? ttl-ms))
          "ttl-ms must be a positive integer or nil")
  {:atom (atom {})
   :name name
   :opts {:max-entries max-entries
          :ttl-ms ttl-ms
          :eviction-policy eviction-policy
          :on-evict on-evict
          :on-sweep on-sweep}})

;; =============================================================================
;; Core operations
;; =============================================================================

(defn- touch-present
  "Touch k in m only if k is still there, as a map. bget decides from an
   earlier read, so k may have been removed since; update would put it back
   as a bare {:last-accessed T} (no :data, no :created-at). An entry that is
   not a map is left as it is."
  [m k]
  (let [current (get m k)]
    (if (map? current)
      (assoc m k (touch-entry current))
      m)))

(defn- dissoc-same
  "Remove k from m only if it still holds the very entry that was judged
   expired. A concurrent rewrite of k since that read must survive.

   identical? is deliberate: only the exact entry value that was read and
   judged may be removed, never a newer value of k. Its cost: if a
   concurrent bget judged the same entry live a moment before the TTL
   boundary and touched it (a new entry value), this call does not reclaim
   it, and the expired entry stays until the next bget or sweep. That is a
   missed reclaim, never a wrong answer."
  [m k entry]
  (if (identical? entry (get m k))
    (dissoc m k)
    m))

(defn ^{:malli/schema '[:=> [:cat [:map [:atom :some] [:opts :map]] :any] :any]} bget
  "Get entry data by key. Touches the entry (updates :last-accessed).
   Returns the data value or nil if not found / expired.

   The answer comes from one read of the map; the write-back is a second
   swap!, which re-checks the map it actually swaps (touch-present,
   dissoc-same), so a writer landing between the two is never undone.
   Removing an expired entry fires :on-evict with :reason :ttl."
  [batom k]
  (let [{:keys [atom opts]} batom
        {:keys [ttl-ms]} opts
        entry (get @atom k)]
    (when entry
      (if (expired? entry ttl-ms)
        (let [[old new] (swap-vals! atom dissoc-same k entry)]
          (when-not (identical? old new)
            (fire-on-evict! batom 1 :ttl (count new)))
          nil)
        (do (swap! atom touch-present k)
            (:data entry))))))

(defn ^{:malli/schema '[:=> [:cat [:map [:atom :some] [:opts :map]] :any :any]
                        [:map [:result :map] [:evicted-count nat-int?]
                         [:eviction-reason [:maybe [:enum :ttl :capacity :ttl+capacity]]]]]}
  bput!
  "Put a single entry. Enforces capacity, evicting per policy when full.
   Returns {:result new-val :evicted-count N :eviction-reason reason}.
   Fires :on-evict callback if evictions occurred."
  [batom k data]
  (let [{:keys [atom opts]} batom
        entry (wrap-entry data)
        result (volatile! nil)
        new-state (swap! atom
                         (fn [m]
                           (let [m' (assoc m k entry)
                                 [m'' evicted reason] (enforce-capacity m' opts)]
                             (vreset! result {:evicted-count evicted
                                              :eviction-reason reason})
                             m'')))
        res @result]
    (fire-on-evict! batom (:evicted-count res) (:eviction-reason res) (count new-state))
    (assoc res :result new-state)))

(defn ^{:malli/schema '[:=> [:cat [:map [:atom :some] [:opts :map]] ifn? [:* :any]]
                        [:map [:result :map] [:evicted-count nat-int?]
                         [:eviction-reason [:maybe [:enum :ttl :capacity :ttl+capacity]]]]]}
  bounded-swap!
  "Like swap! but enforces max-entries, evicting per policy when full.
   f receives the current entry-map and must return a new entry-map.
   Raw entries are maps of key -> {:data X :created-at T :last-accessed T}.

   Returns {:result new-val :evicted-count N :eviction-reason reason}.
   Fires :on-evict callback if evictions occurred."
  [batom f & args]
  (let [{:keys [atom opts]} batom
        result (volatile! nil)
        new-state (swap! atom
                         (fn [m]
                           (let [m' (apply f m args)
                                 [m'' evicted reason] (enforce-capacity m' opts)]
                             (vreset! result {:evicted-count evicted
                                              :eviction-reason reason})
                             m'')))
        res @result]
    (fire-on-evict! batom (:evicted-count res) (:eviction-reason res) (count new-state))
    (assoc res :result new-state)))

(defn ^{:malli/schema '[:=> [:cat [:map [:atom :some] [:opts :map]] :map]
                        [:map [:result :map] [:evicted-count nat-int?]
                         [:eviction-reason [:maybe [:enum :ttl :capacity :ttl+capacity]]]]]}
  bounded-reset!
  "Bulk replacement with size check. new-map must be a map of
   key -> {:data X :created-at T :last-accessed T}.
   Entries exceeding max-entries are evicted per policy.

   Returns {:result new-val :evicted-count N :eviction-reason reason}.
   Fires :on-evict callback if evictions occurred."
  [batom new-map]
  (let [{:keys [atom opts]} batom
        [enforced evicted reason] (enforce-capacity new-map opts)]
    (reset! atom enforced)
    (fire-on-evict! batom evicted reason (count enforced))
    {:result enforced
     :evicted-count evicted
     :eviction-reason reason}))

(defn ^{:malli/schema '[:=> [:cat [:map [:atom :some]]] nat-int?]} bcount
  "Return the number of entries in the bounded atom."
  [batom]
  (count @(:atom batom)))

(defn ^{:malli/schema '[:=> [:cat [:map [:atom :some]]] [:maybe [:sequential :any]]]} bkeys
  "Return the keys of the bounded atom."
  [batom]
  (keys @(:atom batom)))

(defn ^{:malli/schema '[:=> [:cat [:map [:atom :some]]] :nil]} bclear!
  "Clear all entries from the bounded atom."
  [batom]
  (reset! (:atom batom) {})
  nil)

;; =============================================================================
;; Sweep — bulk TTL eviction across all registered atoms
;; =============================================================================

(defn ^{:malli/schema '[:=> [:cat [:map [:atom :some] [:opts :map]] :any]
                        [:map [:name :any] [:evicted-count int?] [:remaining nat-int?]
                         [:duration-ms number?]]]}
  sweep!
  "Evict expired entries from a single bounded atom.
   Returns {:name name-kw :evicted-count N :remaining N :duration-ms N}.
   Fires :on-sweep callback if configured."
  [batom name-kw]
  (let [{:keys [atom opts]} batom
        {:keys [ttl-ms on-sweep]} opts
        start     (System/nanoTime)
        [old new] (if ttl-ms
                    (swap-vals! atom (fn [m] (first (evict-expired m ttl-ms))))
                    (let [m @atom] [m m]))
        result    {:name          name-kw
                   :evicted-count (- (count old) (count new))
                   :remaining     (count new)
                   :duration-ms   (if ttl-ms (/ (- (System/nanoTime) start) 1e6) 0.0)}]
    (when on-sweep
      (try (on-sweep result) (catch Exception _ nil)))
    result))

(defn- error-text
  "\"<class>: <message>\" of a throwable."
  [t]
  (str (.getName (class t)) ": " (ex-message t)))

(defn ^{:malli/schema '[:=> [:cat] [:vector [:map [:name :any] [:evicted-count int?]
                                         [:remaining nat-int?] [:duration-ms number?]
                                         [:error {:optional true} :string]]]]}
  sweep-all!
  "Iterate all registered bounded atoms, evict expired entries.
   Returns vector of per-atom stats, one row per registered atom.

   Each atom is swept on its own: an atom whose sweep throws (any Throwable,
   an Error included) does not stop the sweep of the atoms after it. Its row
   is {:name name-kw :evicted-count 0 :remaining 0 :duration-ms 0.0
       :error \"<class>: <message>\"}: :remaining 0 there means unknown, not
   empty. The failure reaches the caller and the scheduler's
   :on-sweep-complete; hive-dsl itself logs nothing."
  []
  (let [registry @sweepable-registry]
    (mapv (fn [[name-kw batom]]
            (try
              (sweep! batom name-kw)
              (catch Throwable t
                {:name          name-kw
                 :evicted-count 0
                 :remaining     0
                 :duration-ms   0.0
                 :error         (error-text t)})))
          registry)))

;; =============================================================================
;; Auto-sweep scheduler — periodic background sweep (D3)
;; =============================================================================

(defonce ^:private *sweep-scheduler (atom nil))

(defn ^{:malli/schema '[:=> [:cat] [:map [:running? :boolean] [:interval-ms [:maybe int?]]
                                [:last-sweep-at :any] [:sweep-count nat-int?]
                                [:last-error [:maybe [:map [:error :string] [:at :any]]]]]]}
  sweep-scheduler-status
  "Return {:running? bool :interval-ms N :last-sweep-at inst :sweep-count N
   :last-error {:error \"<class>: <message>\" :at inst} or nil}. :last-error
   is the last Throwable a run or its :on-sweep-complete threw."
  []
  (let [state @*sweep-scheduler
        s     (some-> state :sweep-state deref)]
    {:running?      (some? state)
     :interval-ms   (:interval-ms state)
     :last-sweep-at (:last-sweep-at s)
     :sweep-count   (:sweep-count s 0)
     :last-error    (:last-error s)}))

(defn ^{:malli/schema '[:=> [:cat] :nil]} stop-sweep-scheduler!
  "Stop periodic sweep. Idempotent."
  []
  (when-let [state @*sweep-scheduler]
    (try
      (.shutdownNow ^ScheduledThreadPoolExecutor (:executor state))
      (catch Exception _ nil))
    (reset! *sweep-scheduler nil))
  nil)

(defn- sweep-tick!
  "One scheduler run: sweep-all!, count it, hand the rows to on-sweep-complete.
   Catches every Throwable (one escaping a scheduleAtFixedRate task cancels
   every later run) and keeps the last as :last-error {:error :at}."
  [sweep-state on-sweep-complete]
  (try
    (let [results (sweep-all!)]
      (swap! sweep-state #(-> % (update :sweep-count inc)
                              (assoc :last-sweep-at (java.time.Instant/now))))
      (when on-sweep-complete (on-sweep-complete results)))
    (catch Throwable t
      (swap! sweep-state assoc :last-error {:error (error-text t)
                                            :at    (java.time.Instant/now)}))))

(defn ^{:malli/schema '[:function
                        [:=> [:cat] ifn?]
                        [:=> [:cat [:map [:interval-ms {:optional true} pos-int?]
                                    [:on-sweep-complete {:optional true} [:maybe ifn?]]]]
                         ifn?]]}
  start-sweep-scheduler!
  "Start periodic sweep of all registered bounded atoms.
   Returns a stop function. Idempotent — second call is no-op.

   Options:
     :interval-ms       — sweep interval in milliseconds (default: 300000 = 5 min)
     :on-sweep-complete — optional callback (fn [results]) called after each sweep
                           with the vector of per-atom sweep stats"
  ([] (start-sweep-scheduler! {}))
  ([{:keys [interval-ms on-sweep-complete]
     :or {interval-ms 300000}}]
   (if @*sweep-scheduler
     ;; Already running — return existing stop-fn (idempotent)
     stop-sweep-scheduler!
     (let [sweep-state (atom {:sweep-count 0})
           tf (reify ThreadFactory
                (newThread [_ r]
                  (doto (Thread. r "hive-bounded-atom-sweep")
                    (.setDaemon true))))
           executor (ScheduledThreadPoolExecutor. 1 tf)]
       (.scheduleAtFixedRate executor
                             ^Runnable #(sweep-tick! sweep-state on-sweep-complete)
                             (long interval-ms)
                             (long interval-ms)
                             TimeUnit/MILLISECONDS)
       ;; sweep-scheduler-status reads the run counters from sweep-state
       (reset! *sweep-scheduler {:executor    executor
                                 :interval-ms interval-ms
                                 :sweep-state sweep-state})
       stop-sweep-scheduler!))))
