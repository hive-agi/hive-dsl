(ns hive-dsl.adt-fixture-test
  "The generated funeraria legal ADT namespace (test/legal/domain/generated/legal/adt.cljc,
   a verbatim copy of what hive-domain emits) loaded and exercised on every host
   hive-dsl supports. This one file runs under the JVM, ClojureScript (node) and
   babashka; see hive-dsl.cljs-check and the test:bb task for the drivers.

   The compile-time arm of adt-case (a missing arm must fail at macroexpansion)
   is asserted here on the hosts that can expand a macro at runtime (JVM, bb).
   ClojureScript cannot, so hive-dsl.cljs-check asserts it by compiling a
   deliberately non-exhaustive namespace."
  (:require [clojure.test :refer [deftest is testing]]
            [hive-dsl.adt :as adt]
            [legal.domain.generated.legal.adt :as legal]
            [malli.core :as m]))

(def ^:private expected-sums
  {:LegalV1Autoridade     14
   :LegalV1Confianca      3
   :LegalV1Degrau         7
   :LegalV1Especie        4
   :LegalV1EventoIncidente 5
   :LegalV1InvarianteCorpo 4
   :LegalV1Resultado      3
   :LegalV1Risco          7})

(def ^:private corpo-arms
  [:legal.v1.invariante.corpo/conservada
   :legal.v1.invariante.corpo/simetria
   :legal.v1.invariante.corpo/vedacao
   :legal.v1.invariante.corpo/obrigacao])

(defn- thrown
  "ex-data of the innermost throwable carrying any, :no-throw when thunk
   returns. macroexpand wraps a macro's own ex-info in a CompilerException on
   the JVM, so the cause chain is followed."
  [thunk]
  (try (thunk) :no-throw
       (catch #?(:clj Throwable :cljs :default) e
         (loop [t e data nil]
           (if t
             (recur (ex-cause t) (or (ex-data t) data))
             (assoc data ::message (ex-message e)))))))

(defn- corpo-label
  [v]
  (adt/adt-case LegalV1InvarianteCorpo v
    :legal.v1.invariante.corpo/conservada "conservada"
    :legal.v1.invariante.corpo/simetria   "simetria"
    :legal.v1.invariante.corpo/vedacao    "vedacao"
    :legal.v1.invariante.corpo/obrigacao  "obrigacao"))

(deftest all-eight-sums-register-with-their-variants
  (is (= 8 (count expected-sums)))
  (doseq [[type-kw n] expected-sums]
    (testing (str type-kw)
      (is (adt/type-registered? type-kw))
      (is (= n (count (adt/type-variants type-kw))))))
  (testing "the type descriptor vars carry the same variant sets"
    (is (= (adt/type-variants :LegalV1Autoridade) (:variants legal/LegalV1Autoridade)))
    (is (= (set corpo-arms) (:variants legal/LegalV1InvarianteCorpo)))
    (is (= 3 (count (:variants legal/LegalV1Resultado))))))

(deftest enum-constructors-predicates-and-coercion
  (let [permitido (legal/legal-v1-resultado :legal.v1.resultado/permitido)
        criminal  (legal/legal-v1-risco :legal.v1.risco/criminal)]
    (testing "constructor"
      (is (= {:adt/type :LegalV1Resultado :adt/variant :legal.v1.resultado/permitido}
             permitido)))
    (testing "predicate is per-type"
      (is (true? (legal/legal-v1-resultado? permitido)))
      (is (false? (legal/legal-v1-resultado? criminal)))
      (is (true? (legal/legal-v1-risco? criminal)))
      (is (false? (legal/legal-v1-risco? {}))))
    (testing "keyword coercion"
      (is (= permitido (legal/->legal-v1-resultado :legal.v1.resultado/permitido)))
      (is (nil? (legal/->legal-v1-resultado :legal.v1.risco/criminal))))
    (testing "an unknown variant throws ex-info naming the valid ones"
      (let [d (thrown #(legal/legal-v1-resultado :legal.v1.resultado/nope))]
        (is (= :LegalV1Resultado (:type d)))
        (is (= :legal.v1.resultado/nope (:variant d)))
        (is (= 3 (count (:valid-variants d))))))
    (testing "every arm of every enum constructs and is adt-valid?"
      (doseq [kw (:variants legal/LegalV1Autoridade)]
        (is (adt/adt-valid? (legal/legal-v1-autoridade kw))))
      (doseq [kw (:variants legal/LegalV1Degrau)]
        (is (adt/adt-valid? (legal/legal-v1-degrau kw)))))))

(deftest corpo-data-arms-construct-validate-and-roundtrip
  (let [v (legal/legal-v1-invariante-corpo :legal.v1.invariante.corpo/vedacao
                                           {:value {:texto "x"}})]
    (is (= {:adt/type :LegalV1InvarianteCorpo
            :adt/variant :legal.v1.invariante.corpo/vedacao
            :value {:texto "x"}}
           v))
    (is (true? (legal/legal-v1-invariante-corpo? v)))
    (is (= v (adt/validate legal/LegalV1InvarianteCorpo v)))
    (is (= v (-> v adt/serialize adt/deserialize)))
    (testing "a field failing its predicate is refused by validate"
      (let [bad (legal/legal-v1-invariante-corpo :legal.v1.invariante.corpo/vedacao
                                                 {:value 1})
            d (thrown #(adt/validate legal/LegalV1InvarianteCorpo bad))]
        (is (= :LegalV1InvarianteCorpo (:type d)))
        (is (= [{:field :value :error :invalid :value 1}] (:errors d)))))
    (testing "a missing field is refused"
      (let [d (thrown #(adt/validate legal/LegalV1InvarianteCorpo
                                     (legal/legal-v1-invariante-corpo
                                      :legal.v1.invariante.corpo/vedacao)))]
        (is (= [{:field :value :error :missing}] (:errors d)))))))

(deftest malli-schema-validates
  (let [schema legal/LegalV1InvarianteCorpoMalli
        v (legal/legal-v1-invariante-corpo :legal.v1.invariante.corpo/simetria
                                           {:value {}})]
    (testing "the emitted var is one :multi over :adt/variant"
      (is (= :multi (first schema)))
      (is (= {:dispatch :adt/variant} (second schema)))
      (is (= (set corpo-arms) (set (map first (drop 2 schema))))))
    (testing "valid values pass"
      (is (m/validate schema v))
      (doseq [arm corpo-arms]
        (is (m/validate schema (legal/legal-v1-invariante-corpo arm {:value {:a 1}})))))
    (testing "wrong field type, wrong tag, unknown variant fail"
      (is (not (m/validate schema (assoc v :value 1))))
      (is (not (m/validate schema (assoc v :adt/type :LegalV1Resultado))))
      (is (not (m/validate schema {:adt/type :LegalV1InvarianteCorpo
                                   :adt/variant :legal.v1.invariante.corpo/nope
                                   :value {}}))))
    (testing "enum sums project to schemas that accept their own values"
      (is (m/validate legal/LegalV1ResultadoMalli
                      (legal/legal-v1-resultado :legal.v1.resultado/exigido)))
      (is (not (m/validate legal/LegalV1ResultadoMalli
                           (legal/legal-v1-risco :legal.v1.risco/criminal)))))))

(deftest adt-case-dispatches-over-the-corpo-sum
  (doseq [arm corpo-arms]
    (is (= (name arm)
           (corpo-label (legal/legal-v1-invariante-corpo arm {:value {}}))))))

#?(:cljs nil
   :default
   (deftest adt-case-rejects-a-missing-arm-at-macroexpansion
     (testing "a missing arm"
       (let [d (thrown #(macroexpand
                         '(hive-dsl.adt/adt-case LegalV1InvarianteCorpo v
                            :legal.v1.invariante.corpo/conservada 1
                            :legal.v1.invariante.corpo/simetria 2
                            :legal.v1.invariante.corpo/vedacao 3)))]
         (is (= :LegalV1InvarianteCorpo (:type d)))
         (is (= #{:legal.v1.invariante.corpo/obrigacao} (:missing d)))))
     (testing "an unknown arm"
       (let [d (thrown #(macroexpand
                         '(hive-dsl.adt/adt-case LegalV1Resultado v
                            :legal.v1.resultado/permitido 1
                            :legal.v1.resultado/vedado 2
                            :legal.v1.resultado/exigido 3
                            :legal.v1.resultado/typo 4)))]
         (is (= #{:legal.v1.resultado/typo} (:extra d)))))
     (testing "an exhaustive form expands"
       (is (seq? (macroexpand
                  '(hive-dsl.adt/adt-case LegalV1Resultado v
                     :legal.v1.resultado/permitido 1
                     :legal.v1.resultado/vedado 2
                     :legal.v1.resultado/exigido 3)))))
     (testing "an unregistered sum is not silently accepted"
       (let [d (thrown #(macroexpand '(hive-dsl.adt/adt-case NoSuchSum v :a 1)))]
         (is (= 'NoSuchSum (:type d)))))))
