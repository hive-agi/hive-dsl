(ns hive-dsl.resolve-test
  (:require [clojure.string]
            [clojure.test :refer [deftest is testing]]
            [hive-dsl.resolve :as sut]))

(deftest resolves-a-present-symbol
  (testing "a symbol whose namespace is already loaded gives its Var"
    (is (= #'clojure.string/join (sut/try-resolve 'clojure.string/join))))
  (testing "a symbol whose namespace is loaded on demand gives its Var"
    (let [v (sut/try-resolve 'hive-dsl.resolve-fixture.present/answer)]
      (is (var? v))
      (is (= 42 (v))))))

(deftest missing-namespace-gives-nil
  (is (nil? (sut/try-resolve 'hive-dsl.no-such-namespace/anything))))

(deftest missing-var-gives-nil
  (is (nil? (sut/try-resolve 'clojure.string/no-such-var-anywhere))))

(deftest namespace-whose-load-throws-an-error-gives-nil
  (testing "NoClassDefFoundError is an Error, not an Exception; it must not escape"
    (is (nil? (sut/try-resolve 'hive-dsl.resolve-fixture.throwing/never-defined)))))
