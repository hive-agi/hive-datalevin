(ns hive-datalevin.kg.map-growth-child
  "Child-process workload for map-growth-test: readers loop over a store while
   one writer fills it. Growing the LMDB map under those readers kills the JVM
   natively, so this runs only in a JVM of its own, on a store of its own.

   `-main` takes one EDN map and prints one EDN line, prefixed `RESULT `:
     :dir            store directory
     :ambient-mib    value `datalevin.constants/*init-db-size*` is bound to
                     around the open, i.e. the first map size datalevin itself
                     would pick
     :store-opts     extra opts for create-store
     :target-mib     stop writing once data.mdb holds this much
     :max-growths    stop writing once the map grew this often
     :readers        number of reader threads"
  (:require [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [datalevin.constants :as c]
            [datalevin.kv :as kv]
            [hive-datalevin.kg.store :as store]
            [hive-spi.kg.protocol :as kg]
            [taoensso.timbre :as log])
  (:import [datalevin.cpp Env Info]
           [datalevin.db DB]
           [datalevin.dtlvnative DTLV$MDB_envinfo]
           [datalevin.storage Store]
           [java.util Random]))
;; SPDX-License-Identifier: MIT

(def schema
  {:kg-edge/id {:db/unique :db.unique/identity}
   :kg-edge/from {}
   :kg-edge/schema-text {}})

(defn conn-map-mib
  "Map size of the env behind datalevin `conn`, in MiB, asked from LMDB and not
   from the code under test."
  [conn]
  (let [native    (kv/raw-lmdb (.-lmdb ^Store (.-store ^DB @conn)))
        ^Env env  (.get (.getField (class native) "env") native)
        ^Info inf (Info/create env)]
    (try (quot (.me_mapsize ^DTLV$MDB_envinfo (.get inf)) 1048576)
         (finally (.close inf)))))

(defn proc-status
  "Named kB fields of /proc/self/status, in MiB; nil off Linux."
  [& fields]
  (when (.exists (io/file "/proc/self/status"))
    ;; Files/lines, not slurp: `available` on a /proc file throws on newer JDKs.
    (into {}
          (keep (fn [line]
                  (let [[k v] (str/split line #":\s+")]
                    (when (some #{k} fields)
                      [(keyword k) (quot (parse-long (re-find #"\d+" v)) 1024)]))))
          (with-open [r (java.nio.file.Files/newBufferedReader
                         (.toPath (io/file "/proc/self/status")))]
            (vec (line-seq r))))))

(defn- random-text [^Random rnd n]
  (let [sb (StringBuilder.)]
    (while (< (.length sb) n)
      (.append sb (Long/toHexString (.nextLong rnd))))
    (.substring sb 0 n)))

(defn- batch [^Random rnd start n]
  (mapv (fn [i] {:kg-edge/id          (str "e" i)
                 :kg-edge/from        (str "n" (mod i 97))
                 :kg-edge/schema-text (random-text rnd 2000)})
        (range start (+ start n))))

(defn- reader-loop [s running? written reads errors]
  (let [rnd (Random.)]
    (while @running?
      (try
        (let [id (str "e" (.nextInt rnd (int (max 1 @written))))]
          (when-not (= 1 (count (kg/query s '[:find ?e ?t :in $ ?id
                                              :where [?e :kg-edge/id ?id]
                                              [?e :kg-edge/schema-text ?t]]
                                          [id])))
            (swap! errors conj (str "missing " id))))
        (swap! reads inc)
        (catch Throwable t (swap! errors conj (str t)))))))

(defn- cause-data [^Throwable t]
  (->> (iterate ex-cause t) (take-while some?) (keep ex-data) (apply merge {})))

(defn- write-until
  "Transact batches until a stop condition holds. Returns why it stopped."
  [s conn data-file {:keys [target-mib max-growths]} written]
  (let [rnd (Random. 42)]
    (loop [maps [(conn-map-mib conn)]]
      (let [data-mib (quot (.length ^java.io.File data-file) 1048576)]
        (cond
          (>= (dec (count maps)) (or max-growths Long/MAX_VALUE))
          {:stop :growths :maps maps}

          (>= data-mib target-mib)
          {:stop :target :maps maps}

          :else
          (let [r (try (kg/transact! s (batch rnd @written 50)) nil
                       (catch Throwable t t))
                m (conn-map-mib conn)
                maps (if (= m (peek maps)) maps (conj maps m))]
            (if r
              {:stop :error :maps maps :error (ex-message r)
               :err (:err (cause-data r))}
              (do (swap! written + 50) (recur maps)))))))))

(defn run-workload [{:keys [dir ambient-mib store-opts readers] :as opts}]
  (let [s         (store/create-store (merge {:db-path dir :base-schema schema}
                                             store-opts))
        conn      (binding [c/*init-db-size* ambient-mib] (kg/ensure-conn! s))
        data-file (io/file dir "data.mdb")
        written   (atom 0)
        _         (do (kg/transact! s (batch (Random. 1) 0 50))
                      (reset! written 50))
        running?  (atom true)
        reads     (atom 0)
        errors    (atom [])
        threads   (doall (repeatedly
                          readers
                          #(doto (Thread. ^Runnable
                                          (fn [] (reader-loop s running? written reads errors)))
                             (.start))))
        result    (write-until s conn data-file opts written)
        reads-at-stop @reads]
    ;; Keep reading after the last write: a remapped env faults on next use.
    (Thread/sleep 300)
    (reset! running? false)
    (run! #(.join ^Thread %) threads)
    (let [r (merge result
                   {:map-mib      (conn-map-mib conn)
                    :written      @written
                    :visible      (kg/query s '[:find (count ?e) . :where [?e :kg-edge/id _]])
                    :reads        @reads
                    :reads-after-stop (- @reads reads-at-stop)
                    :read-errors  (count @errors)
                    :read-error   (first @errors)
                    :file-mib     (quot (.length data-file) 1048576)
                    :proc         (proc-status "VmSize" "VmRSS" "RssAnon" "RssFile" "VmPTE")})]
      (kg/close! s)
      r)))

(defn -main [arg]
  (log/set-min-level! :error)
  (println "RESULT" (pr-str (run-workload (edn/read-string arg))))
  (flush)
  (shutdown-agents)
  (System/exit 0))
