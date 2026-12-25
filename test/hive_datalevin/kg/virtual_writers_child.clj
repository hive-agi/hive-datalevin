(ns hive-datalevin.kg.virtual-writers-child
  "Child-process workload for platform-thread-test: many virtual threads write
   to, and read from, one store. A write transaction that changes its carrier
   leaves the LMDB write mutex locked for ever, so this runs only in a JVM of
   its own, on a store of its own, and halts that JVM when writes stop.

   `-main` takes one EDN map and prints one EDN line, prefixed `RESULT `:
     :dir         store directory
     :writers     number of virtual writer threads
     :per-writer  transactions of each writer
     :readers     number of virtual reader threads
     :stall-ms    no write finished for this long means frozen"
  (:require [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [hive-datalevin.kg.store :as store]
            [hive-spi.kg.protocol :as kg]
            [taoensso.timbre :as log])
  (:import [com.sun.management HotSpotDiagnosticMXBean
            HotSpotDiagnosticMXBean$ThreadDumpFormat]
           [java.lang.management ManagementFactory]))
;; SPDX-License-Identifier: MIT

(def schema
  {:kg-edge/id {:db/unique :db.unique/identity}
   :kg-edge/from {}
   :kg-edge/schema-text {}})

(defn- edges [w i]
  (mapv (fn [k] {:kg-edge/id          (str w "-" i "-" k)
                 :kg-edge/from        (str "n" (mod i 17))
                 :kg-edge/schema-text (apply str (repeat 20 (str w i k)))})
        (range 5)))

(defn- start-virtual ^Thread [f]
  (.start (Thread/ofVirtual) ^Runnable f))

(defn- in-txn-begin?
  "True when some thread, virtual ones included, stands in mdb_txn_begin."
  [dir]
  (let [f    (io/file dir "threads.txt")
        bean ^HotSpotDiagnosticMXBean
        (ManagementFactory/getPlatformMXBean HotSpotDiagnosticMXBean)]
    (.dumpThreads bean (.getAbsolutePath f)
                  HotSpotDiagnosticMXBean$ThreadDumpFormat/TEXT_PLAIN)
    (str/includes? (slurp f) "mdb_txn_begin")))

(defn- await-writers
  "Wait until `threads` ended or `done` stood still for `stall-ms`. True when
   the writes stopped."
  [threads done stall-ms]
  (loop [seen @done, since (System/nanoTime)]
    (cond
      (not-any? #(.isAlive ^Thread %) threads) false
      (not= seen @done)                        (recur @done (System/nanoTime))
      (> (- (System/nanoTime) since) (* 1000000 (long stall-ms))) true
      :else (do (Thread/sleep 50) (recur seen since)))))

(defn run-workload [{:keys [dir writers per-writer readers stall-ms]}]
  (let [s        (store/create-store {:db-path (str dir "/db") :base-schema schema})
        _        (kg/ensure-conn! s)
        done     (atom 0)
        errors   (atom [])
        running? (atom true)
        guarded  (fn [f] (try (f) (catch Throwable t (swap! errors conj (str t)))))
        ws       (mapv (fn [w]
                         (start-virtual
                          #(dotimes [i per-writer]
                             (guarded (fn [] (kg/transact! s (edges w i))))
                             (swap! done inc))))
                       (range writers))
        rs       (mapv (fn [r]
                         (start-virtual
                          #(while @running?
                             (guarded (fn [] (kg/query s '[:find ?e :in $ ?n
                                                           :where [?e :kg-edge/from ?n]]
                                                       [(str "n" (mod r 17))])))
                             (Thread/sleep 1))))
                       (range readers))
        frozen?  (await-writers ws done stall-ms)
        base     {:jdk     (System/getProperty "java.runtime.version")
                  :cpus    (.availableProcessors (Runtime/getRuntime))
                  :frozen? frozen?
                  :writes  @done
                  :wanted  (* writers per-writer)
                  :errors  (count @errors)
                  :error   (first @errors)}]
    (reset! running? false)
    (if frozen?
      (assoc base :in-txn-begin? (in-txn-begin? dir))
      (do (run! #(.join ^Thread %) rs)
          (let [n (kg/query s '[:find (count ?e) . :where [?e :kg-edge/id _]])]
            (kg/close! s)
            (assoc base :visible n))))))

(defn -main [arg]
  (log/set-min-level! :error)
  (println "RESULT" (pr-str (run-workload (edn/read-string arg))))
  (flush)
  ;; halt: closing a frozen store in a shutdown hook would wait for ever.
  (.halt (Runtime/getRuntime) 0))
