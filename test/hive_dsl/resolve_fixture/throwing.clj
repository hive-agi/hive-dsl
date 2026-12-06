(ns hive-dsl.resolve-fixture.throwing
  "Fixture: loading this namespace throws an Error, as a namespace whose
   transitive dependencies are absent from the classpath does.")

(throw (NoClassDefFoundError. "hive_dsl/resolve_fixture/MissingDependency"))

(defn never-defined [] :unreachable)
