(ns hive-dsl.resolve
  "Late-bound resolution of optional collaborators.

   The one definition of `try-resolve`, for namespaces that reach an optional
   dependency through a fully-qualified symbol instead of a static require."
  (:require [hive-dsl.result :refer [rescue]]))

;; Copyright (C) 2026 Pedro Gomes Branquinho (BuddhiLW) <pedrogbranquinho@gmail.com>
;;
;; SPDX-License-Identifier: LicenseRef-MITNC-1.1

(defn ^{:malli/schema '[:=> [:cat :qualified-symbol] [:maybe [:fn var?]]]}
  try-resolve
  "Fully-qualified symbol -> its Var, or nil. Never throws.

   `rescue` catches ANY Throwable, and that is load-bearing rather than
   defensive: `requiring-resolve` on a namespace whose transitive deps are
   absent throws `NoClassDefFoundError`, which is an Error, not an Exception.
   A guard written as `(guard Exception nil ...)` therefore lets exactly the
   optional-dependency case escape, the one case this helper exists to absorb.

   nil covers a missing namespace, a missing var, and a namespace whose load
   throws. On a host without `requiring-resolve` (ClojureScript and the like)
   there is nothing to resolve late, so the answer is always nil."
  [sym]
  #?(:clj  (rescue nil (requiring-resolve sym))
     :default nil))
