(ns hive-dsl.resolve-fixture.present
  "Fixture: an ordinary, loadable namespace that nothing requires statically,
   so resolving it must load it.")

(defn answer [] 42)
