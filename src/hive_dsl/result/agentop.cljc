(ns hive-dsl.result.agentop
  "Railway-oriented combinators for agent operations.

   Extends hive-dsl.result with additional primitives needed by the agent
   loop, swarm infrastructure, and CRDT-backed shared state:

     tap          — side-effecting inspection (identity for Result value)
     recover      — Err -> Result via a recovery fn
     retry-on     — repeat a Result-producing thunk on matching Err
     backoff-delay-ms — pure retry schedule: exponential or table, capped,
                    optional jitter from an injected random source
     fan-in       — combine coll<Result<a>> into Result<vector<a>>
     with-budget  — atomically deduct cost from a budget atom before op
     with-persona — bind *persona* for the duration of op; enrich Err
     with-crdt    — bind *crdt* for the duration of op (stub — full
                    behavior in T7 once replikativ wrappers land)

   Design notes:
   - Every combinator returns a Result (`{:ok v}` or `{:error k ...}`).
   - No exceptions cross combinator boundaries; thunks that throw are
     left to the caller's own rescue/guard policy from hive-dsl.result.
   - `with-budget` consumes budget whether the thunk returns Ok or Err —
     compute was performed, account for it. Callers wanting refund-on-Err
     should wrap with `recover` + an explicit refund.
   - `*persona*` and `*crdt*` are thread-local dynamic vars; they do NOT
     leak across future/thread boundaries unless caller uses `bound-fn`.
   - Host contract: every combinator but `retry-on` is host-free. `retry-on`
     touches the host only when `:backoff-ms` yields a positive value.
     Parallel fan-out is bounded process and lives in hive-weave.parallel."
  (:require [hive-dsl.result :as r]))

;; =============================================================================
;; Dynamic context
;; =============================================================================

(def ^:dynamic *persona*
  "Currently-bound persona map. Nil outside a `with-persona` scope."
  nil)

(def ^:dynamic *crdt*
  "Currently-bound CRDT ref. Nil outside a `with-crdt` scope.
   T7 will define the ref shape; today it's opaque."
  nil)

;; =============================================================================
;; tap — inspect without unwrapping
;; =============================================================================

(defn ^{:malli/schema '[:=> [:cat :any ifn?] :any]} tap
  "Call f on the Ok value for side effect; return the Result unchanged.
   Err results pass through without invoking f. f's return value is ignored."
  [result f]
  (when (r/ok? result)
    (f (:ok result)))
  result)

;; =============================================================================
;; recover — Err -> Result
;; =============================================================================

(defn ^{:malli/schema '[:=> [:cat :any ifn?] :any]} recover
  "If result is Err, call (f err-map) to produce a recovery Result.
   f's return MUST itself be a Result; if it isn't, it's wrapped in ok.
   Ok results pass through unchanged."
  [result f]
  (if (r/err? result)
    (r/ensure-result (f result))
    result))

;; =============================================================================
;; retry-on — retry a thunk on matching Err
;; =============================================================================

(defn ^{:malli/schema '[:=> [:cat ifn? [:map
                                         [:max {:optional true} pos-int?]
                                         [:pred {:optional true} ifn?]
                                         [:backoff-ms {:optional true} ifn?]]]
                        :any]}
  retry-on
  "Call (thunk) — a 0-arg fn returning a Result. If the Result is Err and
   (pred err) is truthy, wait (backoff-ms attempt) and retry. Stops after
   `:max` total attempts, returning the last Result.

   Options:
     :max        — max attempts (>= 1). Default 3.
     :pred       — (fn [err-result] bool). Default (constantly true).
     :backoff-ms — (fn [attempt] ms). attempt starts at 1. Default (constantly 0)."
  [thunk {:keys [max pred backoff-ms]
          :or {max 3 pred (constantly true) backoff-ms (constantly 0)}}]
  (assert (pos-int? max) "retry-on :max must be a positive integer")
  (loop [attempt 1]
    (let [result (thunk)]
      (cond
        (r/ok? result) result
        (>= attempt max) result
        (not (pred result)) result
        :else (do
                (let [ms (backoff-ms attempt)]
                  (when (pos? ms) (Thread/sleep (long ms))))
                (recur (inc attempt)))))))

;; =============================================================================
;; backoff-delay-ms — the schedule retry-on's :backoff-ms asks for
;; =============================================================================

(def ^:private max-safe-ms
  "2^53: the largest integer every host (a JS double included) holds exactly.
   An uncapped schedule saturates here instead of overflowing."
  9007199254740992)

(defn- unit-draw
  "(rand-fn) clamped into [0, 1]; 0 without a rand-fn."
  [rand-fn]
  (if rand-fn
    (min 1.0 (max 0.0 (double (rand-fn))))
    0.0))

(defn ^{:malli/schema '[:=> [:cat int?
                             [:map
                              [:base-ms {:optional true} [:and number? [:>= 0]]]
                              [:factor {:optional true} [:and number? [:>= 1]]]
                              [:max-ms {:optional true} [:maybe [:and number? [:>= 0]]]]
                              [:first-attempt {:optional true} int?]
                              [:table {:optional true} [:sequential [:and number? [:>= 0]]]]
                              [:jitter {:optional true} [:and number? [:>= 0]]]
                              [:rand-fn {:optional true} ifn?]]]
                        nat-int?]}
  backoff-delay-ms
  "Pure. The wait in ms before the retry after `attempt`.

   n = max(0, attempt - :first-attempt), then
     exponential (default): :base-ms * :factor^n
     table (:table given):  (nth :table n), the last entry repeating past the
                            end; an empty table is 0
   capped at :max-ms (no cap when absent; the value saturates at 2^53 either
   way), plus the jitter share: capped * :jitter * draw, draw = (:rand-fn)
   clamped into [0, 1]. The result is truncated to a whole number of ms.

   Options:
     :base-ms       — first delay (>= 0). Default 0.
     :factor        — growth per attempt (>= 1). Default 2.
     :max-ms        — cap on the delay before jitter. Default none.
     :first-attempt — the attempt number that gets :base-ms. Default 0; pass
                      1 for 1-based counters (retry-on passes attempt >= 1).
                      Attempts below it also get :base-ms.
     :table         — explicit delays, used instead of base * factor^n.
     :jitter        — fraction of the capped delay added at most. Default 0.
     :rand-fn       — 0-arg fn returning a draw in [0, 1), e.g. `rand`. The
                      randomness is injected so the function stays pure:
                      without :rand-fn no jitter is added, whatever :jitter.

   Without jitter the delay never decreases as attempt grows (any :factor
   >= 1, any sorted :table) and never exceeds :max-ms; with jitter it stays
   within :max-ms * (1 + :jitter).

   Feeds retry-on directly:
     (retry-on thunk {:max 5 :backoff-ms #(backoff-delay-ms % {:base-ms 200
                                                              :max-ms 5000
                                                              :first-attempt 1})})"
  [attempt {:keys [base-ms factor max-ms first-attempt table jitter rand-fn]
            :or   {base-ms 0 factor 2 first-attempt 0 jitter 0}}]
  (let [n      (max 0 (- attempt first-attempt))
        raw    (cond
                 (some? table)  (if (seq table) (nth table (min n (dec (count table)))) 0)
                 (zero? base-ms) 0
                 :else           (* (double base-ms) (Math/pow (double factor) (double n))))
        capped (min raw max-safe-ms (if (some? max-ms) max-ms max-safe-ms))
        extra  (if (pos? jitter) (* capped jitter (unit-draw rand-fn)) 0)]
    (long (+ capped extra))))

;; =============================================================================
;; fan-in / fan-out — parallel composition
;; =============================================================================

(defn- collect-results
  "Given a seq of Results (preserving order), return Ok[vs] if all Ok, else
   Err with :err/partials carrying all errs and :err/oks carrying the Oks."
  [results]
  (let [errs (filterv r/err? results)]
    (if (empty? errs)
      (r/ok (mapv :ok results))
      (r/err :partial
             {:err/first (first errs)
              :err/partials errs
              :err/oks (into [] (comp (filter r/ok?) (map :ok)) results)}))))

(defn ^{:malli/schema '[:=> [:cat [:sequential [:or [:map [:ok :any]] [:map [:error :any]]]]]
                        [:or [:map [:ok [:vector :any]]] [:map [:error [:= :partial]]]]]}
  fan-in
  "Combine a collection of Results into a single Result.
   All Ok -> Ok of a vector of unwrapped values, order preserved.
   Any Err -> Err with :err/first, :err/partials, :err/oks."
  [results]
  (collect-results (vec results)))

;; =============================================================================
;; with-budget — monotonic atomic deduction
;; =============================================================================

(defn- deduct-or-fail!
  "Atomically deduct cost from budget-atom iff remaining >= cost.
   Returns [:deducted new-remaining] or [:exhausted current-remaining].

   Decision is made from `old` (pre-CAS value), not by comparing old/new —
   that way cost=0 on a budget of 0 still counts as :deducted (legitimate
   no-op) rather than :exhausted."
  [budget-atom cost]
  (loop []
    (let [old @budget-atom
          new (if (>= old cost) (- old cost) old)]
      (if (compare-and-set! budget-atom old new)
        (if (>= old cost)
          [:deducted new]
          [:exhausted old])
        (recur)))))

(defn ^{:malli/schema '[:=> [:cat :some [:int {:min 0}] ifn?]
                        [:or [:map [:ok :any]] [:map [:error :any]]]]}
  with-budget
  "Atomically deduct cost from budget-atom, then run (op) — a 0-arg thunk
   returning a Result. If remaining < cost, returns
   Err :budget-exhausted (op is NOT invoked and NO deduction occurs).

   budget-atom must be a plain Clojure atom holding a non-negative integer.
   Deduction is monotonic and safe under concurrent callers (swap-vals!).

   Design: budget is consumed whether op succeeds or fails. Compute was
   performed; account for it. Callers wanting refund-on-Err can compose
   with `recover` that performs an explicit `(swap! budget-atom + cost)`."
  [budget-atom cost op]
  (assert (nat-int? cost) "with-budget cost must be a non-negative integer")
  (let [[status remaining] (deduct-or-fail! budget-atom cost)]
    (case status
      :exhausted (r/err :budget-exhausted
                        {:budget/remaining remaining
                         :budget/needed cost})
      :deducted (r/ensure-result (op)))))

;; =============================================================================
;; with-persona — bind persona, enrich Err on exit
;; =============================================================================

(defn ^{:malli/schema '[:=> [:cat [:maybe :map] ifn?]
                        [:or [:map [:ok :any]] [:map [:error :any]]]]}
  with-persona
  "Bind *persona* to the given persona map while running (op) — a 0-arg
   thunk returning a Result. If op returns Err, merge `:persona/id` (from
   persona) into the error map so downstream observers see attribution.

   persona is expected to be a map with at least `:persona/id`."
  [persona op]
  (binding [*persona* persona]
    (let [result (r/ensure-result (op))]
      (if (and (r/err? result)
               (contains? persona :persona/id))
        (assoc result :persona/id (:persona/id persona))
        result))))

;; =============================================================================
;; with-crdt — bind crdt ref (T2 stub; T7+ adds full semantics)
;; =============================================================================

(defn ^{:malli/schema '[:=> [:cat :any ifn?] [:or [:map [:ok :any]] [:map [:error :any]]]]}
  with-crdt
  "Bind *crdt* to the given CRDT ref while running (op) — a 0-arg thunk
   returning a Result. T2 stub: simply threads the binding through.
   T7 will add merge hooks + reconciliation callbacks."
  [crdt-ref op]
  (binding [*crdt* crdt-ref]
    (r/ensure-result (op))))
