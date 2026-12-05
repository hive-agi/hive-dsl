(ns hive-dsl.adt
  "Closed algebraic data types (ADTs) with keyword dispatch.

   defadt defines sum types that are:
   - Closed at definition site (variant set is fixed at macro-expansion time)
   - Dispatched via keyword (works with Clojure `case`)
   - Coercible from keywords (:event/started → variant value)
   - Serializable as plain EDN maps (round-trip safe)
   - Registered in a global type registry

   Runtime representation: plain maps with :adt/type and :adt/variant keys.
   This keeps ADT values printable, serializable, and compatible with all
   Clojure map operations.

   Usage:
     ;; Data-carrying variants
     (defadt EventType
       \"Event types for hivemind communication.\"
       [:event/started   {:task string?}]
       [:event/progress  {:message string?}])

     ;; Enum variants (no associated data)
     (defadt SpawnMode
       \"Agent spawn modes.\"
       :spawn/vterm
       :spawn/headless)

     ;; Mixed
     (defadt Shape
       [:shape/circle {:radius number?}]
       [:shape/rect   {:w number? :h number?}]
       :shape/point)

   Generated API:
     (event-type :event/started {:task \"X\"})  ; constructor
     (event-type? x)                           ; type predicate
     (->event-type :event/started)             ; keyword coercion
     (adt-case EventType evt                   ; exhaustive match
       :event/started  (str (:task evt))
       :event/progress (str (:message evt)))"
  (:require [clojure.set :as set]
            [clojure.string :as str])
  #?(:cljs (:require-macros [hive-dsl.adt])))

;; =============================================================================
;; ADT Registry (parallel to result.taxonomy registry)
;; =============================================================================

(defonce registry (atom {}))

(alter-meta! (var registry) assoc :private true)

(defn ^{:malli/schema '[:=> [:cat :keyword [:map [:variants [:set :keyword]]]]
                        [:map-of :keyword :map]]}
  register-type!
  "Register an ADT type with its variant set and schemas.
   Called by defadt macro — not for direct use.

   `type-meta` may carry `:owner`, the namespace the sum is declared in.
   Throws when a DIFFERENT owner redeclares `type-kw` with a variant set that
   disagrees with the standing one. Redeclaring from the same owner is a
   reload and is allowed; agreeing variant sets from two owners are allowed."
  [type-kw type-meta]
  (let [{prior-owner :owner prior-variants :variants} (get @registry type-kw)
        {owner :owner variants :variants} type-meta]
    (when (and prior-owner owner
               (not= prior-owner owner)
               (not= (set prior-variants) (set variants)))
      (throw (ex-info (str "ADT " type-kw " is already declared by " prior-owner
                           " with a different variant set, and " owner
                           " is redeclaring it. The registry is keyed by the type's"
                           " BARE NAME and adt-case resolves through it, so every match"
                           " site would be checked against whichever namespace loaded"
                           " last. Rename one sum, or have one namespace re-export the"
                           " other.")
                      {:type type-kw
                       :declared-by prior-owner
                       :redeclared-by owner
                       :only-in-declared (set/difference (set prior-variants) (set variants))
                       :only-in-redeclared (set/difference (set variants) (set prior-variants))})))
    (swap! registry assoc type-kw type-meta)))

(defn ^{:malli/schema '[:=> [:cat] [:map-of :keyword :map]]} registered-types
  "Return the map of all registered ADT types."
  []
  @registry)

(defn ^{:malli/schema '[:=> [:cat :any] :boolean]} type-registered?
  "True if the given type keyword is registered."
  [type-kw]
  (contains? @registry type-kw))

(defn ^{:malli/schema '[:=> [:cat :any] [:maybe [:set :keyword]]]} type-variants
  "Return the set of variant keywords for a registered type.
   Returns nil if type is not registered."
  [type-kw]
  (get-in @registry [type-kw :variants]))

;; =============================================================================
;; ADT Value Operations
;; =============================================================================

(defn ^{:malli/schema '[:=> [:cat :any] :any]} adt-type
  "Extract the type keyword from an ADT value."
  [x]
  (when (map? x) (:adt/type x)))

(defn ^{:malli/schema '[:=> [:cat :any] :any]} adt-variant
  "Extract the variant keyword from an ADT value."
  [x]
  (when (map? x) (:adt/variant x)))

(defn ^{:malli/schema '[:=> [:cat :any] :boolean]} adt?
  "True if x is any ADT value (has :adt/type and :adt/variant keys)."
  [x]
  (and (map? x)
       (contains? x :adt/type)
       (contains? x :adt/variant)))

(defn ^{:malli/schema '[:=> [:cat :any] :boolean]} adt-valid?
  "True if x is a valid ADT value with a registered type and known variant."
  [x]
  (and (adt? x)
       (let [type-kw (:adt/type x)
             variant (:adt/variant x)]
         (and (type-registered? type-kw)
              (contains? (type-variants type-kw) variant)))))

(defn ^{:malli/schema '[:=> [:cat :any] [:maybe :map]]} adt-data
  "Extract the data fields from an ADT value (everything except :adt/type and :adt/variant)."
  [x]
  (when (map? x)
    (dissoc x :adt/type :adt/variant)))

;; =============================================================================
;; Construction & Coercion
;; =============================================================================

(defn ^{:malli/schema '[:function
                        [:=> [:cat :any :any] [:map [:adt/type :any] [:adt/variant :any]]]
                        [:=> [:cat :any :any [:maybe :map]] [:map [:adt/type :any] [:adt/variant :any]]]]}
  make-variant
  "Construct an ADT variant value. Low-level constructor — prefer the
   generated constructor from defadt for validation.

   (make-variant :EventType :event/started {:task \"X\"})
   => {:adt/type :EventType, :adt/variant :event/started, :task \"X\"}"
  ([type-kw variant-kw]
   {:adt/type type-kw :adt/variant variant-kw})
  ([type-kw variant-kw data]
   (if (and data (seq data))
     (merge {:adt/type type-kw :adt/variant variant-kw} data)
     {:adt/type type-kw :adt/variant variant-kw})))

(defn ^{:malli/schema '[:=> [:cat :any :any] [:maybe [:map [:adt/type :keyword] [:adt/variant :any]]]]}
  coerce-keyword
  "Coerce a keyword to an ADT variant value (no data fields).
   Returns nil if the keyword is not a valid variant of the type.

   (coerce-keyword :EventType :event/started)
   => {:adt/type :EventType, :adt/variant :event/started}"
  [type-kw variant-kw]
  (when (and (type-registered? type-kw)
             (contains? (type-variants type-kw) variant-kw))
    (make-variant type-kw variant-kw)))

;; =============================================================================
;; Serialization (EDN round-trip)
;; =============================================================================

(defn ^{:malli/schema '[:=> [:cat :any] [:maybe [:map [:adt/type :any] [:adt/variant :any]]]]}
  serialize
  "Serialize an ADT value to a plain map (EDN-safe).
   This is effectively identity since ADT values ARE plain maps,
   but ensures the return is a plain hash-map (not a record or subtype)."
  [x]
  (when (adt? x) (into {} x)))

(defn ^{:malli/schema '[:=> [:cat :any] [:maybe [:map [:adt/type :any] [:adt/variant :any]]]]}
  deserialize
  "Deserialize a plain map to a validated ADT value.
   Returns the map if valid, nil otherwise.

   (deserialize {:adt/type :EventType, :adt/variant :event/started, :task \"X\"})
   => {:adt/type :EventType, :adt/variant :event/started, :task \"X\"}"
  [m]
  (when (and (map? m)
             (contains? m :adt/type)
             (contains? m :adt/variant)
             (let [type-kw (:adt/type m)
                   variant (:adt/variant m)]
               (and (type-registered? type-kw)
                    (contains? (type-variants type-kw) variant))))
    m))

;; =============================================================================
;; Schema Validation (opt-in, like spec instrumentation)
;; =============================================================================

(defn ^{:malli/schema '[:=> [:cat [:map [:variants [:set :keyword]]] :any] :map]} validate
  "Validate an ADT value against its type's schema.
   Returns the value if valid, throws ex-info if invalid.
   Use for boundary validation (API entry points, deserialization).

   type-meta is the var value from defadt (e.g. EventType).

   (validate EventType (event-type :event/started {:task \"X\"}))
   => {:adt/type :EventType, :adt/variant :event/started, :task \"X\"}"
  [type-meta x]
  (let [type-kw (:type type-meta)
        variants (:variants type-meta)
        schemas (:schemas type-meta)]
    (when-not (map? x)
      (throw (ex-info "ADT value must be a map"
                      {:type type-kw :value x})))
    (when-not (= (:adt/type x) type-kw)
      (throw (ex-info (str "Type mismatch: expected " type-kw
                           ", got " (:adt/type x))
                      {:expected type-kw :actual (:adt/type x)})))
    (let [variant (:adt/variant x)]
      (when-not (contains? variants variant)
        (throw (ex-info (str "Unknown variant: " variant)
                        {:type type-kw :variant variant
                         :valid-variants variants})))
      (when-let [schema (get schemas variant)]
        (let [errors (into []
                           (keep (fn [[field pred]]
                                   (let [v (get x field ::missing)]
                                     (cond
                                       (= v ::missing)
                                       {:field field :error :missing}

                                       (not (pred v))
                                       {:field field :error :invalid :value v}))))
                           schema)]
          (when (seq errors)
            (throw (ex-info "Schema validation failed"
                            {:type type-kw :variant variant
                             :errors errors}))))))
    x))

;; =============================================================================
;; Variant Declaration Parsing (used by defadt macro)
;; =============================================================================

(defn- parse-variant-decl
  "Parse a variant declaration form.
   Keyword → {:variant kw :schema nil}
   [keyword schema-map] → {:variant kw :schema schema-map}"
  [v]
  (cond
    (keyword? v)
    {:variant v :schema nil}

    (and (vector? v) (= 2 (count v)) (keyword? (first v)) (map? (second v)))
    {:variant (first v) :schema (second v)}

    (and (vector? v) (= 1 (count v)) (keyword? (first v)))
    {:variant (first v) :schema nil}

    :else
    (throw (ex-info (str "Invalid variant declaration: " (pr-str v)
                         ". Expected keyword or [keyword schema-map].")
                    {:variant v}))))

(defn- camel->kebab
  "Convert CamelCase to kebab-case: EventType -> event-type, HTTPRequest ->
   http-request. A character walk, not regex replacement: group references
   (\"$1\") and fn replacements behave differently on Basilisp, whose
   (get v -1) also answers the LAST element, hence the (pos? i) guard.
   A hyphen goes before an upper-case char that follows a lower-case letter
   or a digit, or that ends an acronym (upper-case, then lower-case): the two
   rules of the regex version, and nothing after a separator."
  [s]
  (let [cs  (mapv str (str s))
        up? (fn [c] (and c (not= c (str/lower-case c))))
        lo? (fn [c] (and c (not= c (str/upper-case c))))
        dg? (fn [c] (and c (contains? #{"0" "1" "2" "3" "4" "5" "6" "7" "8" "9"} c)))]
    (str/lower-case
     (apply str (map-indexed (fn [i c]
                               (let [p (when (pos? i) (get cs (dec i))) q (get cs (inc i))]
                                 (if (and (up? c) p
                                          (or (lo? p) (dg? p) (and (up? p) (lo? q))))
                                   (str "-" c)
                                   c)))
                             cs)))))

(def pred-table
  "THE predicate table: core predicate symbol -> the evaluated predicate fn.
   Every key is also a malli built-in predicate schema, measured (malli 0.20.2)
   to compile under malli.core/schema. Both projections derive from this ONE
   map: pred-sym->malli (symbols, at macroexpansion) and
   hive-dsl.adt.schema/pred->schema (evaluated fns, at runtime).
   pos? is deliberately absent: the core fn throws on a non-number where the
   malli schema answers false, so upgrading it would change validation."
  {'any? any? 'boolean? boolean? 'double? double? 'float? float?
   'fn? fn? 'int? int? 'integer? integer? 'keyword? keyword?
   'map? map? 'nat-int? nat-int? 'neg-int? neg-int? 'nil? nil?
   'number? number? 'pos-int? pos-int? 'seq? seq? 'sequential? sequential?
   'set? set? 'string? string? 'symbol? symbol? 'vector? vector?
   'ifn? ifn? 'coll? coll? 'some? some?
   ;; associative? is exported but left UNDEFINED on the class-free hosts:
   ;; clo[t]ure (and the native runtimes) export the name without a definition,
   ;; so evaluating it there throws "The variable clojure.core/associative? is
   ;; unbound" and takes the whole namespace down with it. The fallback is
   ;; malli's own meaning of :associative -- a map or a vector -- so validation
   ;; is unchanged everywhere the real predicate exists.
   'associative? #?(:clj associative? :cljs associative?
                    :default (fn [x] (or (map? x) (vector? x))))
   'seqable? seqable? 'ident? ident?
   ;; uuid? and inst? are undefined on the same hosts, for the same reason.
   ;; uuid? falls back to string?, which is what malli's :uuid means to NAME
   ;; (a uuid as text); inst? falls back to nil?/string?/number?, malli's
   ;; :inst being a point in time that a native host holds as text or millis.
   'uuid? #?(:clj uuid? :cljs uuid? :default string?)
   'inst? #?(:clj inst? :cljs inst?
             :default (fn [x] (or (nil? x) (string? x) (number? x))))})

(def validate-only-preds
  "Table entries whose malli schema compiles but has NO generator (measured:
   malli.generator/generate throws). They validate; they do not generate."
  #{'fn?})

(def pred-sym->malli
  "Predicate symbol -> symbolic malli schema (generator-capable, EDN-safe).
   Derived from pred-table; entries in validate-only-preds validate but have
   no generator."
  (into {} (map (fn [[sym _]] [sym sym])) pred-table))

(defn- core-sym?
  "True when x is the symbol named sym-name, bare or qualified with
   clojure.core / cljs.core (so clojure.core/some-fn and some-fn both match,
   but my/some-fn does not). A non-symbol answers false instead of throwing."
  [x sym-name]
  (and (symbol? x) (= sym-name (name x))
       (contains? #{nil "clojure.core" "cljs.core"} (namespace x))))

(defn- pred-sym->schema
  "Upgrade a declared field predicate to its symbolic malli schema when known;
   otherwise keep it as [:fn pred-sym] (validate-only, no generator).
   Two structural rewrites at macroexpansion, only over table-covered preds:
   (some-fn nil? p) -> [:maybe p], and (constantly true) -> :any."
  [pred-sym]
  (cond
    (contains? pred-sym->malli pred-sym)
    (get pred-sym->malli pred-sym)

    (and (seq? pred-sym)
         (core-sym? (first pred-sym) "some-fn")
         (= 3 (count pred-sym))
         (core-sym? (second pred-sym) "nil?")
         (contains? pred-sym->malli (nth pred-sym 2)))
    [:maybe (get pred-sym->malli (nth pred-sym 2))]

    (and (seq? pred-sym)
         (core-sym? (first pred-sym) "constantly")
         (= 2 (count pred-sym))
         (true? (second pred-sym)))
    :any

    :else
    [:fn pred-sym]))

(defn- variants->malli-form
  "Build the ONE malli :multi schema form (dispatch :adt/variant) for PARSED
   variant declarations, at macroexpansion time. Field predicates are upgraded
   through pred-sym->schema, so the emitted var is generator-capable and
   EDN-safe wherever the table covers the predicates."
  [type-kw parsed]
  (into [:multi {:dispatch :adt/variant}]
        (map (fn [{:keys [variant schema]}]
               [variant (into [:map
                               [:adt/type [:= type-kw]]
                               [:adt/variant [:= variant]]]
                              (map (fn [[field pred-sym]]
                                     [field (pred-sym->schema pred-sym)]))
                              schema)]))
        parsed))

;; =============================================================================
;; defadt Macro
;; =============================================================================

(defmacro defadt
  "Define a closed algebraic data type (sum type) with keyword dispatch.

   Each variant is either:
   - A bare keyword (enum variant, no associated data)
   - A vector [keyword schema-map] (data variant with typed fields)

   Generates:
   - `TypeName` var with type metadata {:type :TypeName :variants #{...} :schemas {...}}
   - `TypeNameMalli` var: ONE malli :multi schema (dispatch :adt/variant) for the
     whole ADT. Known core predicate symbols are upgraded to symbolic malli
     schemas at macroexpansion time, so the var is generator-capable and
     EDN-safe out of the box; unknown predicates stay [:fn pred] (validate-only)
   - `type-name` constructor fn (kebab-case of TypeName)
   - `type-name?` predicate fn
   - `->type-name` keyword coercion fn (returns nil for invalid keywords)

   The variant set is built once at load time from an emitted vector and read
   back from `TypeName`; it is never embedded as a set literal in the expansion.

   The type registry is keyed by the type's BARE NAME, so declaring a name
   another namespace already declared with a DIFFERENT variant set throws.

   Example:
     (defadt EventType
       \"Event types for hivemind communication.\"
       [:event/started   {:task string?}]
       [:event/progress  {:message string?}]
       :event/completed)

     (event-type :event/started {:task \"X\"})
     ;; => {:adt/type :EventType, :adt/variant :event/started, :task \"X\"}

     (event-type? x) ;; => true/false

     EventTypeMalli ;; => [:multi {:dispatch :adt/variant} ...]"
  {:arglists '([type-name docstring? & variants])}
  [type-name & body]
  (let [[docstring variants] (if (string? (first body))
                               [(first body) (rest body)]
                               [nil body])
        type-kw (keyword (name type-name))
        owner (if-let [cljs-ns (:ns &env)]
                (str (:name cljs-ns))
                (str *ns*))
        parsed (mapv parse-variant-decl variants)
        _ (when (empty? parsed)
            (throw (ex-info (str "defadt " type-name " requires at least one variant")
                            {:type type-name})))
        variant-kws (mapv :variant parsed)
        variant-set (set variant-kws)
        _ (when (not= (count variant-kws) (count variant-set))
            (let [dupes (into [] (comp (filter #(> (val %) 1)) (map key))
                              (frequencies variant-kws))]
              (throw (ex-info (str "Duplicate variants in defadt " type-name ": " dupes)
                              {:type type-name :duplicates dupes}))))
        schemas-form (into {} (keep (fn [{:keys [variant schema]}]
                                      (when schema [variant schema]))
                                    parsed))
        kname (camel->kebab (name type-name))
        constructor-sym (symbol kname)
        pred-sym (symbol (str kname "?"))
        coerce-sym (symbol (str "->" kname))
        malli-sym (symbol (str (name type-name) "Malli"))
        variants-ref `(:variants ~type-name)]
    (register-type! type-kw {:variants variant-set :schemas schemas-form :owner owner})
    `(do
       (def ~(vary-meta type-name
                        (fn [m]
                          ;; Written as a plain let rather than cond->: clo[t]ure
                          ;; mis-expands a threaded (assoc k v), reaching assoc at
                          ;; arity 2 ("assoc got 2 args, which is the wrong
                          ;; arity") and refusing the whole defining namespace.
                          (let [m (assoc m
                                         :doc (or docstring (str "ADT type " type-kw))
                                         :adt-type type-kw)]
                            (if (:ns &env)
                              (assoc m :adt-variants variant-kws)
                              m))))
         {:type ~type-kw
          :variants (set ~variant-kws)
          :schemas ~schemas-form})

       (def ~malli-sym
         ~(str "Malli :multi schema (dispatch :adt/variant) for " (name type-name)
               " — generator-capable and EDN-safe wherever pred-sym->malli covers"
               " the declared field predicates.")
         '~(variants->malli-form type-kw parsed))

       (register-type! ~type-kw {:variants ~variants-ref
                                 :schemas ~schemas-form
                                 :owner ~owner})

       (defn ~constructor-sym
         ~(str "Construct a " (name type-name) " variant.\n"
               "  (" kname " variant-keyword) for enum variants\n"
               "  (" kname " variant-keyword data-map) for data variants\n\n"
               "  Throws ex-info for unknown variants.")
         ([variant-kw#]
          (when-not (contains? ~variants-ref variant-kw#)
            (throw (ex-info (str "Unknown " ~(name type-name) " variant: " variant-kw#)
                            {:type ~type-kw
                             :variant variant-kw#
                             :valid-variants ~variants-ref})))
          {:adt/type ~type-kw :adt/variant variant-kw#})
         ([variant-kw# data#]
          (when-not (contains? ~variants-ref variant-kw#)
            (throw (ex-info (str "Unknown " ~(name type-name) " variant: " variant-kw#)
                            {:type ~type-kw
                             :variant variant-kw#
                             :valid-variants ~variants-ref})))
          (merge {:adt/type ~type-kw :adt/variant variant-kw#} data#)))

       (defn ~pred-sym
         ~(str "True if x is a " (name type-name) " ADT value.")
         [x#]
         (and (map? x#) (= (:adt/type x#) ~type-kw)))

       (defn ~coerce-sym
         ~(str "Coerce a keyword to a " (name type-name) " variant (no data fields).\n"
               "  Returns nil if keyword is not a valid variant.")
         [kw#]
         (when (contains? ~variants-ref kw#)
           {:adt/type ~type-kw :adt/variant kw#}))

       ~type-kw)))

;; =============================================================================
;; adt-case: Exhaustive Pattern Matching
;; =============================================================================

#?(:clj
   (defn- cljs-declared-variants
     "Variant set of the defadt named by type-ref, read from the ClojureScript
      analyzer's namespace table, or nil. The registry is JVM state filled by
      defadt MACROEXPANSION; a compiler process that reuses a cached analysis of
      the defadt namespace (a fresh shadow-cljs or cljs.build.api process, or an
      incremental rebuild) never expands it, so the registry is empty there.
      defadt stamps :adt-variants on the var, and the analyzer keeps var meta in
      the cached analysis. Matched by bare name, like the registry; two
      namespaces declaring the name with different variant sets are refused."
     [type-ref]
     (when-let [compiler (some-> (requiring-resolve 'cljs.env/*compiler*) deref)]
       (let [def-sym (symbol (name type-ref))
             found (into #{}
                         (keep (fn [ns-map]
                                 (some-> (get-in ns-map [:defs def-sym :meta :adt-variants])
                                         set)))
                         (vals (:cljs.analyzer/namespaces @compiler)))]
         (when (> (count found) 1)
           (throw (ex-info (str "Ambiguous ADT type " type-ref
                                ": namespaces declare it with different variant sets")
                           {:type type-ref :variant-sets found})))
         (first found)))))

(defmacro adt-case
  "Exhaustive pattern match on an ADT value's variant keyword.

   Checks at macro-expansion time that all variants are covered — compile-time
   exhaustiveness checking. Uses `case` under the hood for O(1) dispatch.

   type-ref must be a symbol naming a defadt type (e.g. EventType), or a type
   metadata map. The type's defadt namespace must be required so the type is
   in the registry at macro-expansion time.

   (adt-case EventType evt
     :event/started   (str \"task: \" (:task evt))
     :event/progress  (str \"msg: \" (:message evt))
     :event/completed \"done\")

   Compile-time error if:
   - Any variant is missing (non-exhaustive)
   - Any unknown variant is listed (typo detection)"
  [type-ref expr & clauses]
  (when-not (even? (count clauses))
    (throw (ex-info "adt-case requires even number of clauses (variant expr pairs)"
                    {:type type-ref :clause-count (count clauses)})))
  (let [type-meta (cond
                    (symbol? type-ref)
                    (let [type-kw (keyword (name type-ref))]
                      (if-let [vs (or (type-variants type-kw)
                                      #?(:clj (when (:ns &env)
                                                (cljs-declared-variants type-ref))
                                         :default nil))]
                        {:type type-kw :variants vs}
                        (throw (ex-info (str "Cannot resolve ADT type: " type-ref
                                             ". Is its defadt namespace required?")
                                        {:type type-ref}))))

                    (map? type-ref)
                    type-ref

                    :else
                    (throw (ex-info "adt-case type must be a symbol or type metadata map"
                                    {:type type-ref})))
        variants (:variants type-meta)
        _ (when-not variants
            (throw (ex-info (str "Not an ADT type: " type-ref " (no :variants key)")
                            {:type type-ref :meta type-meta})))
        clause-pairs (partition 2 clauses)
        covered (set (map first clause-pairs))
        missing (set/difference variants covered)
        extra (set/difference covered variants)]
    (when (seq missing)
      (throw (ex-info (str "Non-exhaustive adt-case for "
                           (:type type-meta) ": missing " missing)
                      {:type (:type type-meta)
                       :missing missing
                       :covered covered})))
    (when (seq extra)
      (throw (ex-info (str "Unknown variants in adt-case for "
                           (:type type-meta) ": " extra)
                      {:type (:type type-meta)
                       :extra extra
                       :valid variants})))
    `(case (:adt/variant ~expr)
       ~@(mapcat identity clause-pairs))))
