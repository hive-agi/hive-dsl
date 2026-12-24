(ns hive-dsl.result
  "Lightweight Result monad for railway-oriented error handling.

   ok  results: {:ok value}
   err results: {:error category ...extra-data}"
  #?(:cljs (:require-macros [hive-dsl.result])))

(defn ^{:malli/schema '[:=> [:cat :any] [:map [:ok :any]]]} ok
  "Wrap a value in a success Result."
  [value]
  {:ok value})

(defn ^{:malli/schema '[:function
                        [:=> [:cat :keyword] [:map [:error :keyword]]]
                        [:=> [:cat :keyword [:maybe :map]] [:map [:error :any]]]]}
  err
  "Create an error Result with category keyword and optional data map."
  ([category]
   {:error category})
  ([category data]
   (merge {:error category} data)))

(defn ^{:malli/schema '[:=> [:cat :any] :boolean]} ok?
  "True if result is a success."
  [r]
  (and (map? r) (contains? r :ok)))

(defn ^{:malli/schema '[:=> [:cat :any] :boolean]} err?
  "True if result is an error."
  [r]
  (and (map? r) (contains? r :error)))

(defn ^{:malli/schema '[:=> [:cat :any ifn?] :any]} bind
  "Monadic bind. If result is ok, applies f to the unwrapped value.
   If result is err, short-circuits and returns the error unchanged.
   f must return a Result."
  [result f]
  (if (ok? result)
    (f (:ok result))
    result))

(defn ^{:malli/schema '[:=> [:cat :any ifn?] :any]} map-ok
  "Functor map over ok values. Applies f to the unwrapped value and
   re-wraps in ok. Errors pass through unchanged.
   Unlike bind, f returns a plain value (not a Result)."
  [result f]
  (if (ok? result)
    (ok (f (:ok result)))
    result))

(defn ^{:malli/schema '[:=> [:cat :any ifn?] :any]} map-err
  "Map over error values. Applies f to the error map (without :error key)
   and merges result back. Ok values pass through unchanged.
   f receives the full error result map."
  [result f]
  (if (err? result)
    (f result)
    result))

(defmacro let-ok
  "Monadic let for Results. Binds :ok values; short-circuits on first error.

   (let-ok [x (may-fail)
            y (use x)]
     (ok (+ x y)))

   Strict: every Result-bound RHS MUST evaluate to a Result map
   (`{:ok ..}` or `{:error ..}`). A non-Result value throws `ex-info`
   with category `:result/non-result-binding` and the offending binding
   symbol + form.

   Pure-binding escape hatch: use `:let [v expr ...]` to bind plain
   (non-Result) values inline, mirroring re-frame's `let-fx` and Clojure's
   `for`/`doseq` :let support."
  [bindings & body]
  (cond
    (empty? bindings)
    `(do ~@body)

    (= :let (first bindings))
    (let [[_ let-bindings & rest-bindings] bindings]
      (when-not (vector? let-bindings)
        (throw (ex-info "let-ok :let requires a vector of bindings"
                        {:category :result/let-ok-malformed-let
                         :got      let-bindings})))
      `(let ~let-bindings
         (let-ok ~(vec rest-bindings) ~@body)))

    :else
    (let [[sym expr & rest-bindings] bindings
          r         (gensym "r")
          type-expr (if (:ns &env)
                      (list 'some-> r 'type 'pr-str)
                      (list 'some-> r 'class '.getName))]
      `(let [~r ~expr]
         (cond
           (ok? ~r)  (let [~sym (:ok ~r)]
                       (let-ok ~(vec rest-bindings) ~@body))
           (err? ~r) ~r
           :else
           (throw (ex-info
                    (str "let-ok binding `" '~sym
                         "` produced a non-Result value. "
                         "Wrap pure transformations in r/ok, use :let for "
                         "pure bindings, or move them outside let-ok.")
                    {:category :result/non-result-binding
                     :binding  '~sym
                     :form     '~expr
                     :type     ~type-expr
                     :value    ~r})))))))

(defn ^{:malli/schema '[:=> [:cat :any] [:or [:map [:ok :any]] [:map [:error :any]]]]}
  ensure-result
  "If x is already a Result (ok or err), return as-is. Otherwise wrap in ok.
   Used by ok-> and ok->> for smart-wrapping step results."
  [x]
  (if (or (ok? x) (err? x))
    x
    (ok x)))

(defmacro ok->
  "Thread-first through Results with smart-wrap. Each step receives the
   unwrapped :ok value. If a step returns a Result, use it directly (bind).
   If it returns a plain value, auto-wrap in ok (fmap). Short-circuits on
   first error.

   Like some-> but with Result-based error info instead of nil.

   (ok-> (validate-order order catalog)   ;; switch: may return err
         price-order                       ;; pure: auto-wrapped in ok
         (acknowledge create-letter)       ;; switch: may return err
         log-order)                        ;; side-effect: auto-wrapped"
  [expr & forms]
  (let [g (gensym "ok__")
        ;; Each step is applied with an explicit call rather than `->`, because
        ;; a step whose head is itself a form -- `((fn [x] ...))` -- is exactly
        ;; the shape clo[t]ure's threading gets wrong ("Class of 2 does not
        ;; extend protocol IFn"). A list step is spliced into call position and
        ;; anything else becomes the callee; that is `->`'s meaning here, and it
        ;; reads identically on a host whose `->` is fine.
        ;;
        ;; The one remaining wrinkle is clo[t]ure's READER: it has already
        ;; rewritten `((fn [x] ..))` into `(%invoke (fn [x] ..))`, so there the
        ;; argument belongs AFTER the function, not in front of it. Both
        ;; spellings of the marker are matched: it is lower-case on the JVM and
        ;; ClojureScript, and SBCL upcases the uninterned read symbol.
        steps (map (fn [step]
                     (let [unwrapped (list :ok g)
                           invoke? (and (seq? step) (symbol? (first step))
                                        (contains? #{"%invoke" "%INVOKE"}
                                                   (name (first step)))
                                        (= 2 (count step)))]
                       `(if (err? ~g) ~g
                            (ensure-result
                             ~(cond
                                invoke?
                                (list (first step) (second step) unwrapped)

                                (seq? step)
                                (list* (first step) unwrapped (rest step))

                                :else
                                (list step unwrapped))))))
                   forms)]
    `(let [~g (ensure-result ~expr)
           ~@(interleave (repeat g) steps)]
       ~g)))

(defmacro ok->>
  "Thread-last through Results with smart-wrap. Like ok-> but threads the
   unwrapped value in last position.

   (ok->> (ok [1 2 3 4])
          (map inc)
          (reduce +))"
  [expr & forms]
  (let [g (gensym "ok__")
        steps (map (fn [step] `(if (err? ~g) ~g
                                   (ensure-result (->> (:ok ~g) ~step))))
                   forms)]
    `(let [~g (ensure-result ~expr)
           ~@(interleave (repeat g) steps)]
       ~g)))

(defn- host-exception
  "Catch class for an Exception-only handler, chosen for the EXPANSION host.
   :default on ClojureScript, python/Exception on Basilisp, 'Exception elsewhere
   (JVM, ClojureCLR, ClojureWasm, clojurust)."
  [cljs?]
  (cond
    cljs? :default
    :else #?(:lpy 'python/Exception :default 'Exception)))

(defmacro try-effect
  "Execute body in try/catch, returning ok on success or err on exception.
   Category defaults to :effect/exception.

   (try-effect (do-side-effect!))
   => (ok result) or (err :effect/exception {:message \"...\"})"
  [& body]
  (let [e         (gensym "e")
        catch-sym (host-exception (boolean (:ns &env)))]
    `(try
       (ok (do ~@body))
       (catch ~catch-sym ~e
         (err :effect/exception {:message (ex-message ~e)
                                 :class  (str (type ~e))})))))

(defmacro try-effect*
  "Like try-effect but with a custom error category.

   (try-effect* :io/read-failure (slurp path))
   => (ok content) or (err :io/read-failure {:message \"...\"})"
  [category & body]
  (let [e         (gensym "e")
        catch-sym (host-exception (boolean (:ns &env)))]
    `(try
       (ok (do ~@body))
       (catch ~catch-sym ~e
         (err ~category {:message (ex-message ~e)
                         :class  (str (type ~e))})))))

(defn- jvm-class?
  "True when THIS build can resolve `sym` as a class, probed at macroexpansion
   time. Hard `false` on ClojureScript: there `resolve` is a compile-time macro
   over its quoted symbol, so the analyzer resolves that symbol in this
   namespace and warns on every host-only name (`clojure.lang`) even though the
   probe only ever matters where the macro really expands. A reader conditional
   keeps the probe on the hosts that have classes (the JVM, and ClojureCLR for
   its own names) and off every class-free one."
  [sym]
  #?(:clj (boolean (resolve sym))
     :cljr (boolean (resolve sym))
     :default false))

(defn- host-catch-all
  "Catch class for a catch-everything handler, chosen for the EXPANSION host.
   'Throwable where the host has it, :default otherwise (ClojureScript and the
   class-free native runtimes)."
  [cljs?]
  (cond
    cljs?                   :default
    (jvm-class? 'Throwable) 'Throwable
    :else                   #?(:cljr 'Exception :lpy 'python/Exception :default :default)))

(defn- host-meta-check
  "Form testing whether `sym` can carry metadata on the EXPANSION host.
   Falls back to `coll?` where neither IWithMeta nor IObj exists; nil and
   scalars then read as metadata-incapable, which matches the documented
   fallback behaviour."
  [cljs? sym]
  (cond
    cljs?                           (list 'satisfies? 'cljs.core/IWithMeta sym)
    (jvm-class? 'clojure.lang.IObj) (list 'instance? 'clojure.lang.IObj sym)
    :else                           (list 'coll? sym)))

(defmacro try-effect-throwable*
  "Like try-effect* but catches ANY Throwable (not just Exception) on the JVM.
   Use ONLY at supervision boundaries where an Error must degrade to an err
   Result instead of aborting — e.g. addon/manifest loading, where a
   NoClassDefFoundError/LinkageError at `require` time or an AssertionError
   from a `:pre`/`:post`/`assert`/slot `:validate` would otherwise skip every
   later step. Returns the same ok/err shape as `try-effect*`, so `ok?`/`:ok`
   work unchanged.

   Contract: the caller MUST re-log the returned `:class`. Do NOT use this to
   silently swallow a genuine OutOfMemoryError — inspect `:class` and re-raise
   or surface fatal Errors rather than treating them as recoverable.

   (try-effect-throwable* :addon/load-failed (require ns-sym))
   => (ok result) or (err :addon/load-failed {:message \"...\" :class \"...\"})"
  [category & body]
  (let [e         (gensym "e")
        catch-sym (host-catch-all (boolean (:ns &env)))]
    `(try
       (ok (do ~@body))
       (catch ~catch-sym ~e
         (err ~category {:message (ex-message ~e)
                         :class  (str (type ~e))})))))

;; --- rescue / guard: Erlang-inspired two-tier error handling -----------------
;;
;; Erlang's `catch Expr`  → rescue  (supervision boundary, catches everything)
;; Erlang's `try-catch`   → guard   (selective, catches specific class)
;;
;; Both return fallback with error info as metadata. No logging, no strings.

(defn- rescue-expand
  "Private pure expansion builder for the rescue-macro family.
   Produces a try/catch form with optional logging preamble.

   catch-sym — class/form to catch (Throwable, Exception, :default)
   log?      — true to emit logging preamble (rescue-log / rescue-ex-log)
   label     — label form; emitted in :label metadata key (only when log? true)
   fallback  — fallback value form
   body      — seq of body forms (the protected expressions)
   cljs?     — true for ClojureScript expansion"
  [catch-sym log? label fallback body cljs?]
  (let [e          (gensym "e")
        fb         (gensym "fb")
        meta-check (host-meta-check cljs? fb)]
    `(try ~@body
          (catch ~catch-sym ~e
            ~@(when log?
                (let [wf (gensym "warn-fn")]
                  [`(when-let [~wf (resolve-warn-fn)]
                      (~wf ~e (str ~label " failed: " (ex-message ~e))))]))
            (let [~fb ~fallback]
              (if ~meta-check
                (with-meta ~fb
                  ~(if log?
                     `{::error {:message (ex-message ~e)
                                :label   ~label
                                :form    ~(str (first body))}}
                     `{::error {:message (ex-message ~e)
                                :form    ~(str (first body))}}))
                ~fb))))))

(defmacro rescue
  "Supervision boundary — catch ANY throwable, return fallback.
   Like Erlang's `catch Expr`: never let a failure propagate.
   Error context attached via Clojure metadata, not logging.

   (rescue []  (traverse ids))        ;; => [] on failure, error in ^{::error {...}}
   (rescue nil (get-entry id))        ;; => nil on failure (nil can't carry meta)
   (rescue {}  (compute-stats data))  ;; => {} on failure, (::error (meta result)) for details

   Error data shape: {::error {:message \"...\" :form \"(traverse ids)\"}}"
  [fallback & body]
  (let [cljs?     (boolean (:ns &env))
        catch-sym (host-catch-all cljs?)]
    (rescue-expand catch-sym false nil fallback body cljs?)))

(defmacro rescue-ex
  "Exception-only — catch Exception, NOT Error. Prefer this unless you are
   at a true supervision boundary where Error propagation must be stopped.

   (rescue-ex []  (traverse ids))        ;; => [] on failure, error in ^{::error {...}}
   (rescue-ex nil (get-entry id))        ;; => nil on failure (nil can't carry meta)

   Error data shape: {::error {:message \"...\" :form \"(traverse ids)\"}}"
  [fallback & body]
  (let [cljs?     (boolean (:ns &env))
        catch-sym (host-exception (boolean (:ns &env)))]
    (rescue-expand catch-sym false nil fallback body cljs?)))

(defmacro guard
  "Selective catch — like rescue but for a specific Throwable subclass.
   Like Erlang's `try ... catch Class:Reason`: structured error handling
   where you care WHAT failed.

   (guard Exception [] (risky-call))            ;; catch Exception only
   (guard java.io.IOException nil (slurp path)) ;; catch IOException only
   (guard AssertionError nil (validated-call x)) ;; catch :pre/:post failures

   Error data shape: {::error {:message \"...\" :form \"(risky-call)\"}}"
  [catch-class fallback & body]
  (let [cljs?      (boolean (:ns &env))
        e          (gensym "e")
        fb         (gensym "fb")
        meta-check (if cljs?
                     (list 'satisfies? 'cljs.core/IWithMeta fb)
                     (list 'instance? 'clojure.lang.IObj fb))]
    `(try ~@body
          (catch ~catch-class ~e
            (let [~fb ~fallback]
              (if ~meta-check
                (with-meta ~fb {::error {:message (ex-message ~e)
                                         :form    ~(str (first body))}})
                ~fb))))))

;; --- try-ordered: ordered per-class catch, one handler per class -------------
;;
;; The one thing the rescue family cannot say: a REAL Java try with several
;; `catch` clauses, each dispatching on a class, in the order written. `guard`
;; catches ONE class; `rescue`/`rescue-ex` catch everything once. An
;; interceptor that must answer 413 for FileUploadException, IOException and
;; ExceptionInfo, and 400 for anything else, needs four ordered clauses, each
;; seeing the exception AND the original context, returning a PLAIN updated
;; context -- not a Result.
;;
;; Semantics, all of them Java's:
;;   - the first matching class wins;
;;   - a subclass listed after its superclass is UNREACHABLE, so the macro
;;     REFUSES that ordering at expansion (isAssignableFrom on the resolved
;;     classes): the shadowing rule turned into a compile error;
;;   - a throw inside a handler propagates, as it would in Java;
;;   - the value is the body's on success, a handler's on catch: PLAIN, never
;;     wrapped (the interceptor edge wants a context, not a railway).

(defn- resolve-catch-class
  "Resolve `sym` to a Class at macroexpansion time, or nil where this host has
   no class to resolve (ClojureScript, the class-free native runtimes) or the
   symbol names no class. nil disables the ordering refusal for that clause;
   the emitted `catch` then fails the host's own compiler, which is the right
   place for that error."
  [sym]
  #?(:clj
     (when (symbol? sym)
       (let [v (try (ns-resolve *ns* sym) (catch Throwable _ nil))]
         (cond
           (class? v)                        v
           (and (var? v) (class? (deref v))) (deref v)
           ;; ns-resolve has already loaded a dotted name by itself. No
           ;; Class/forName here: ClojureWasm reads this branch too, has no
           ;; Class, and would fail to load the whole namespace.
           :else nil)))
     :default nil))

(defn- try-ordered-clause-class
  "The Class a clause dispatches on: the resolved class for a class clause, or
   the host's Exception for `:else` (the catch-all). nil where no class can be
   resolved."
  [c]
  (if (= :else c)
    #?(:clj Exception :default nil)
    (resolve-catch-class c)))

(defn- clause-catch-sym
  "The symbol a `try-ordered` clause catches on: the host's Exception for
   `:else`, the clause's own symbol on ClojureScript (there is no class to
   resolve, and `class?` is JVM-only), else the resolved class's name so the
   emitted `catch` is the canonical one."
  [cljs? c]
  (if (= :else c)
    (host-exception cljs?)
    (if cljs?
      c
      (let [rc (resolve-catch-class c)]
        (if #?(:cljs false :default (class? rc))
          (symbol (.getName ^Class rc))
          c)))))

(defn- check-try-ordered-clauses!
  "Refuse, at macroexpansion, a clause the JVM would never reach: a subclass
   listed after its superclass (the earlier catch already claims every
   instance), or any clause after `:else`. The test is `isAssignableFrom` on
   the RESOLVED classes -- Java's own shadowing rule. Clauses whose class
   cannot be resolved are skipped (the host's compiler surfaces those)."
  [clauses]
  #?(:clj
     (let [n (count clauses)]
       (dotimes [i n]
         (let [c (first (nth clauses i))]
           (when (and (= :else c) (< (inc i) n))
             (throw (ex-info (str "try-ordered: clause " (inc i)
                                  " follows :else and can never be reached")
                             {:category :result/try-ordered-unreachable-clause
                              :clause   c :index i})))))
       (doseq [i (range n)
               j (range (inc i) n)]
         (let [ci (first (nth clauses i))
               cj (first (nth clauses j))
               ki (try-ordered-clause-class ci)
               kj (try-ordered-clause-class cj)]
           (when (and ki kj (not= :else ci)
                      (.isAssignableFrom ^Class ki ^Class kj))
             (throw (ex-info
                     (str "try-ordered: clause " (inc j) " (" cj ") is unreachable -- "
                          "clause " (inc i) " (" ci ") is its superclass and matches "
                          "every instance first")
                     {:category      :result/try-ordered-unreachable-clause
                      :earlier       ci :later cj
                      :earlier-index i  :later-index j}))))))
     :default nil))

(defmacro try-ordered
  "Java's ordered per-class `catch`, as one form, returning a PLAIN value.

   `ctx`     -- the context expression, evaluated once and handed to whichever
                handler fires, so a handler sees the exception and the
                ORIGINAL context.
   `clauses` -- an ordered vector of `[Class handler]`, plus at most one
                `[:else handler]` as the LAST clause (the catch-all).
                `handler` is an expression called as `(handler exception ctx)`;
                its value is the macro's value.
   `body`    -- the protected expressions; their value is the macro's value
                when nothing throws.

   The first matching class wins. A subclass listed after its superclass is
   unreachable and the macro REFUSES that ordering at expansion. `:else`
   catches Exception (not Error) on the JVM, and `:default` on ClojureScript,
   where the ordering refusal is skipped too (there are no classes to reason
   about). A throw inside a handler propagates unchanged.

   (r/try-ordered ctx
     [[java.io.FileNotFoundException (fn [e ctx] (log/warn (ex-message e))
                                       (assoc ctx :status 413))]
      [java.io.IOException            (fn [e ctx] (log/warn (ex-message e))
                                       (assoc ctx :status 413))]
      [clojure.lang.ExceptionInfo     (fn [e ctx] (log/warn (ex-message e))
                                       (assoc ctx :status 413))]
      [:else                          (fn [e ctx] (log/error e)
                                       (assoc ctx :status 400
                                                  :body {:error (ex-message e)}))]]
     (parse-multipart req))"
  [ctx clauses & body]
  (when-not (vector? clauses)
    (throw (ex-info "try-ordered: clauses must be a vector of [Class handler] or [:else handler]"
                    {:category :result/try-ordered-malformed-clauses :got clauses})))
  (doseq [clause clauses]
    (when-not (and (vector? clause) (= 2 (count clause))
                   (let [c (first clause)] (or (symbol? c) (= :else c)))
                   (some? (second clause)))
      (throw (ex-info "try-ordered: each clause must be [Class handler] or [:else handler]"
                      {:category :result/try-ordered-malformed-clauses
                       :clause   clause}))))
  (let [cljs? (boolean (:ns &env))]
    (when-not cljs?
      (check-try-ordered-clauses! clauses))
    (let [ctx# (gensym "ctx")
          e#   (gensym "e")
          catches
          (for [[c h] clauses]
            `(catch ~(clause-catch-sym cljs? c) ~e# (~h ~e# ~ctx#)))]
      `(let [~ctx# ~ctx]
         (try
           (do ~@body)
           ~@catches)))))

(defn ^{:malli/schema '[:=> [:cat ifn? :any] :any]} on-error
  "Middleware: inspect rescue result, call handler-fn if error metadata present.
   Composes with rescue — rescue captures, on-error reacts.

   (on-error (fn [{:keys [message form]}] (log/error \"failed:\" message))
             (rescue {} (risky-call)))

   handler-fn receives: {:message \"...\" :form \"(risky-call)\"}
   Returns the rescue result unchanged (transparent middleware)."
  [handler-fn result]
  (when-let [err (::error (meta result))]
    (handler-fn err))
  result)

(defn ^{:malli/schema '[:=> [:cat ifn? ifn?] ifn?]} with-error-handler
  "HOF middleware: wrap a rescue-fn with an error callback.
   Creates a composed fn that calls handler-fn on rescue failures.

   (def safe-parse (with-error-handler
                     (rescue-fn #(parse %) nil)
                     (fn [{:keys [message]}] (log/warn \"parse failed:\" message))))
   (safe-parse input)"
  [rescue-wrapped-fn handler-fn]
  (fn [& args]
    (let [result (apply rescue-wrapped-fn args)]
      (on-error handler-fn result))))

(defn ^{:malli/schema '[:function [:=> [:cat ifn?] ifn?] [:=> [:cat ifn? :any] ifn?]]}
  rescue-fn
  "Wrap f: on throwable return fallback (default nil). For keep/map pipelines.
   Eliminates (keep (fn [x] (try (f x) (catch Exception _ nil))) coll).

   (keep (rescue-fn #(parse %)) items)           ;; nil on error → filtered by keep
   (map  (rescue-fn #(parse %) :not-found) items) ;; :not-found on error"
  ([f] (rescue-fn f nil))
  ([f fallback]
   (fn [& args]
     (try (apply f args)
          (catch #?(:clj Throwable :cljs :default :cljr Exception :lpy python/Exception :default :default) _ fallback)))))

(defn ^{:malli/schema '[:function [:=> [:cat :some ifn?] ifn?] [:=> [:cat :some ifn? :any] ifn?]]}
  guard-fn
  "Like rescue-fn but catches a specific class. For selective pipelines.

   (keep (guard-fn Exception #(parse %)) items)
   (map  (guard-fn IOException #(read %) :missing) items)

   Host-bound: `catch-class` is a host class and the dispatch goes through
   `instance?`, so this needs a host with classes (JVM, ClojureWasm). Use
   `rescue-fn` where the code must also run on a class-free runtime."
  ([catch-class f] (guard-fn catch-class f nil))
  ([catch-class f fallback]
   (fn [& args]
     (try (apply f args)
          (catch #?(:clj Throwable :cljs :default :cljr Exception :lpy python/Exception :default :default) t
            (if (instance? catch-class t)
              fallback
              (throw t)))))))

;; --- rescue-log / rescue-interrupt: logging and cancellation sugar ----------
;;
;; Base primitives alongside `rescue`/`guard`. They have direct try/catch
;; in the expansion because that is the canonical definition of the
;; sugar — callers then use `rescue-log` / `rescue-interrupt` INSTEAD of
;; raw try/catch at their own call sites.
;;
;; `rescue` + manual `on-error` + log + error-map reshape is 6+ lines of
;; boilerplate (see hive-knowledge.structural.core/ensure-require for the
;; motivating pattern). These combinators compress it to one form.
;;
;; Dependency note: `clojure.tools.logging/warn` is resolved at runtime
;; via `requiring-resolve` so hive-dsl itself does not hard-depend on
;; c.t.l. If the logger is absent, logging is a silent no-op.

(defn ^{:malli/schema '[:=> [:cat] [:maybe ifn?]]} resolve-warn-fn
  "Best-effort lookup of clojure.tools.logging/warn. Returns fn or nil.
   Public because rescue-log/rescue-interrupt macros expand to call sites
   that resolve this var in the caller's namespace. Returns nil on any host
   without runtime var resolution (logger degrades silently)."
  []
  #?(:clj  (rescue nil (requiring-resolve 'clojure.tools.logging/warn))
     :cljs nil
     :default nil))

(defmacro rescue-log
  "Like `rescue`, but logs the exception via `clojure.tools.logging/warn`
   under `label` before returning `fallback`. Combines rescue + log +
   error-map reshape into one form. Replaces the common pattern of
   `(try body (catch Exception e (log/warn e ...) fallback))`.

   (rescue-log \"ensure-require\" nil (risky-op))
   ;; => (risky-op) result on success, nil + warn-log on failure

   `label` — short call-site identifier, appears in log output
   `fallback` — returned on any throwable caught
   Logger degrades silently where clojure.tools.logging is absent (always on
   cljs and on the class-free native runtimes)."
  [label fallback & body]
  (let [cljs?     (boolean (:ns &env))
        catch-sym (host-catch-all cljs?)]
    (rescue-expand catch-sym true label fallback body cljs?)))

(defmacro rescue-ex-log
  "Exception-only — like `rescue-log` but catches Exception, NOT Error.
    Prefer this unless you are at a true supervision boundary where Error
    propagation must be stopped.

   (rescue-ex-log \"ensure-require\" nil (risky-op))
   ;; => (risky-op) result on success, nil + warn-log on failure

   `label` — short call-site identifier, appears in log output
   `fallback` — returned on any Exception caught
   An Error propagates unchanged.
   Logger degrades silently where clojure.tools.logging is absent (always on
   cljs and on the class-free native runtimes)."
  [label fallback & body]
  (let [cljs?     (boolean (:ns &env))
        catch-sym (host-exception (boolean (:ns &env)))]
    (rescue-expand catch-sym true label fallback body cljs?)))

(defmacro rescue-interrupt
  "Like `rescue-log`, but treats `InterruptedException` as a silent
   cancellation signal: re-interrupts the current thread and returns
   `fallback` WITHOUT logging. Other throwables fall through to
   `rescue-log` semantics (log + fallback).

   On cljs there is no thread interruption — degrades to `rescue-log`.

   (rescue-interrupt \"query-axioms-worker\" []
     (query-scoped-entries store q))"
  [label fallback & body]
  (if (:ns &env)
    `(rescue-log ~label ~fallback ~@body)
    (let [e  (gensym "e")
          fb (gensym "fb")
          wf (gensym "warn-fn")]
      `(try ~@body
            (catch InterruptedException _#
              (.interrupt (Thread/currentThread))
              ~fallback)
            (catch Throwable ~e
              (when-let [~wf (resolve-warn-fn)]
                (~wf ~e (str ~label " failed: " (ex-message ~e))))
              (let [~fb ~fallback]
                (if (instance? clojure.lang.IObj ~fb)
                  (with-meta ~fb {::error {:message (ex-message ~e)
                                           :label   ~label
                                           :form    ~(str (first body))}})
                  ~fb)))))))
