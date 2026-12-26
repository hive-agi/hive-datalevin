(ns hive-datalevin.kg.map-size
  "Keeps the LMDB map of an open store at one size.

   Datalevin answers a full map by multiplying it by ten and remapping it at
   once, without waiting for readers. A reader then touches unmapped memory and
   the whole JVM dies. LMDB allows a map to change size only while no
   transaction is active in the process, and that holds only at open. So:

   1. a store is opened with a map large enough not to fill (`open-size-mib`),
   2. once open its map is pinned (`pin!`): a write that does not fit is refused
      with `:err :storage/map-full` instead of remapping under the readers.

   A store opened with datalevin's WAL is not remapped either, but when the map
   fills after the log record is durable datalevin answers
   `:error :txlog/write-committed` with the refusal as a cause, takes no more
   writes, and applies that record at the next open.

   Step 2 wraps a private datalevin fn. If a later datalevin drops or inlines
   it, `pin!` logs an error at open and only step 1 protects the store."
  (:require [clojure.java.io :as io]
            [datalevin.binding.cpp]
            [datalevin.constants :as c]
            [datalevin.kv :as kv]
            [hive-dsl.result :refer [rescue]]
            [taoensso.timbre :as log])
  (:import [datalevin.binding.cpp CppLMDB]
           [datalevin.cpp Env Info]
           [datalevin.db DB]
           [datalevin.dtlvnative DTLV$MDB_envinfo]
           [datalevin.storage Store]
           [java.util Collections Map WeakHashMap]))
;; SPDX-License-Identifier: MIT

(def ^:private mib 1048576)

(def default-map-size-mib
  "First map size of a store, in MiB (100 GiB). It reserves address space only:
   the file grows with its data and untouched pages take no memory."
  102400)

;; -----------------------------------------------------------------------------
;; Size at open
;; -----------------------------------------------------------------------------

(defn- file-mib
  "Length of the store's data file in MiB, rounded up; 0 when there is none."
  [db-path]
  (let [len (.length (io/file db-path c/data-file-name))]
    (quot (+ len (dec mib)) mib)))

(defn- writemap? [conn-opts]
  (boolean (some #{:writemap} (get-in conn-opts [:kv-opts :flags]))))

(defn open-size-mib
  "Map size in MiB to open the store with, or nil to leave datalevin's own.

   `map-size-mib` (default `default-map-size-mib`) is a lower bound: a file that
   fills more than half of it gets twice its own size, so opening a store again
   is enough to make room after a refused write.

   With the `:writemap` env flag LMDB extends the file to the size of the map.
   Such a store gets exactly the `map-size-mib` it asks for, and nil without
   one."
  [{:keys [db-path map-size-mib conn-opts]}]
  (when-not (or (nil? map-size-mib) (pos-int? map-size-mib))
    (throw (ex-info ":map-size-mib must be a positive integer"
                    {:db-path db-path :map-size-mib map-size-mib
                     :err :storage/bad-map-size})))
  (if (writemap? conn-opts)
    map-size-mib
    (max (or map-size-mib default-map-size-mib)
         (* 2 (file-mib db-path)))))

(defn open-with-size
  "Call `open` (0-arg) on this thread with datalevin's first map size set to
   `size-mib`; nil leaves it alone. Datalevin's own `:mapsize` option is ignored
   for a file that exists, the var is read for both."
  [size-mib open]
  (if size-mib
    (binding [c/*init-db-size* size-mib] (open))
    (open)))

;; -----------------------------------------------------------------------------
;; Pin while open
;; -----------------------------------------------------------------------------

(defonce ^:private ^Map pinned
  ;; Env -> db-path. Weak: an env leaves with its store.
  (Collections/synchronizedMap (WeakHashMap.)))

(defn- env-map-mib [^Env env]
  (let [info (Info/create env)]
    (try (quot (.me_mapsize ^DTLV$MDB_envinfo (.get info)) mib)
         (finally (.close info)))))

(defn- refuse-growth! [env db-path]
  (let [size (env-map-mib env)]
    (log/error "Datalevin map is full, write refused"
               {:path db-path :map-size-mib size})
    (throw (ex-info (str "Datalevin map is full at " size " MiB: write refused, "
                         "the map is not grown while the store is open. Before "
                         "reset-conn! or reopening, stop all readers and writers "
                         "and wait for them to finish (see :map-size-mib).")
                    {:err :storage/map-full
                     :db-path db-path
                     :map-size-mib size
                     :retryable? false}))))

(def ^:private growth-var
  "Datalevin's only caller of mdb_env_set_mapsize (1.2.13)."
  'datalevin.binding.cpp/up-db-size)

(defn- guarded
  "`grow` that refuses for a pinned env. Other envs (datalevin's temporary spill
   stores, stores opened by someone else) keep upstream behaviour."
  [grow]
  (let [^Map pins pinned]
    (with-meta
      (fn [env]
        (if-let [db-path (.get pins env)]
          (refuse-growth! env db-path)
          (grow env)))
      {::guard pins})))

(defn install-guard!
  "Intercept datalevin's map growth; idempotent, and effective again after a
   reload of datalevin. Returns false when growth cannot be intercepted: the var
   is gone, or its calls are directly linked."
  []
  (locking pinned
    (let [grow (resolve growth-var)]
      (cond
        (or (nil? grow) (Boolean/getBoolean "clojure.compiler.direct-linking"))
        false

        ;; Each namespace generation protects the stores in its own registry.
        (identical? pinned (::guard (meta @grow))) true

        :else (do (alter-var-root grow guarded) true)))))

(defn- conn-env ^Env [conn]
  (rescue nil
    (let [native (kv/raw-lmdb (.-lmdb ^Store (.-store ^DB @conn)))]
      (.-env ^CppLMDB native))))

(defn pin!
  "Fix the map of the freshly opened `conn` at its current size, before the conn
   is handed to any reader. Returns that size in MiB, or nil when the map could
   not be pinned (logged: such a store is still remapped when full)."
  [conn db-path]
  (let [env (conn-env conn)]
    (if (and env (install-guard!))
      (do (.put pinned env (str db-path))
          (env-map-mib env))
      (log/error "Datalevin map not pinned: when full it is remapped under readers"
                 {:path db-path :local-env? (some? env)}))))
