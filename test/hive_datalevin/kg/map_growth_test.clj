(ns hive-datalevin.kg.map-growth-test
  "An open store never changes the size of its LMDB map: growth remaps it under
   the readers and kills the JVM. The concurrent cases run in a child JVM, which
   may die. They assert the map size, so they fail on growth whether or not the
   growth happened to crash."
  (:require [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [datalevin.constants :as c]
            [datalevin.core :as d]
            [hive-datalevin.kg.map-growth-child :as child]
            [hive-datalevin.kg.map-size :as map-size]
            [hive-datalevin.kg.store :as store]
            [hive-spi.kg.protocol :as kg])
  (:import [java.io RandomAccessFile]
           [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]
           [java.util.concurrent TimeUnit]))
;; SPDX-License-Identifier: MIT

(defn- tmp-dir []
  (str (Files/createTempDirectory "dtlv-map" (make-array FileAttribute 0))))

(defn- delete-tree! [dir]
  (run! #(.delete ^java.io.File %) (reverse (file-seq (io/file dir)))))

(defmacro ^:private with-tmp
  {:clj-kondo/lint-as 'clojure.core/fn}
  [[dir] & body]
  `(let [~dir (tmp-dir)]
     (try ~@body (finally (delete-tree! ~dir)))))

(defn- run-child
  "Run the reader/writer workload in its own JVM. Returns {:exit :result :out}."
  [dir opts]
  (let [out  (io/file dir "child.out")
        proc (-> (ProcessBuilder.
                  ^java.util.List
                  [(str (System/getProperty "java.home") "/bin/java")
                   "-Xmx512m" "-XX:-CreateCoredumpOnCrash"
                   (str "-XX:ErrorFile=" dir "/hs_err.log")
                   "-cp" (System/getProperty "java.class.path")
                   "clojure.main" "-m" "hive-datalevin.kg.map-growth-child"
                   (pr-str (assoc opts :dir (str dir "/db")))])
                 (.redirectErrorStream true)
                 (.redirectOutput out)
                 (.start))
        done (.waitFor proc 600 TimeUnit/SECONDS)]
    (when-not done (.waitFor (.destroyForcibly proc)))
    (let [text (slurp out)]
      {:exit   (if done (.exitValue proc) :timeout)
       :result (some #(when (str/starts-with? % "RESULT ") (edn/read-string (subs % 7)))
                     (str/split-lines text))
       :out    text})))

(deftest a-store-passes-the-old-growth-step-without-growing
  ;; Datalevin alone opens this store at 5 MiB and remaps it when that is full.
  (with-tmp [dir]
    (let [{:keys [exit result out]}
          (run-child dir {:ambient-mib 5 :target-mib 12 :readers 8})]
      (is (= 0 exit) out)
      (is (= [map-size/default-map-size-mib] (:maps result)) "one size throughout")
      (is (= :target (:stop result)))
      (is (= (:written result) (:visible result)))
      (is (pos? (:reads result)))
      (is (= 0 (:read-errors result)) (:read-error result)))))

(deftest a-full-map-refuses-the-write-while-readers-go-on
  (with-tmp [dir]
    (let [{:keys [exit result out]}
          (run-child dir {:ambient-mib 5 :target-mib 12 :readers 8
                          :store-opts {:map-size-mib 5}})]
      (is (= 0 exit) out)
      (is (= [5] (:maps result)) "the map was not grown")
      (is (= [:error :storage/map-full] [(:stop result) (:err result)]))
      (is (= (:written result) (:visible result)) "every accepted write, no more")
      (is (pos? (:reads-after-stop result)) "reads continue after the refusal")
      (is (= 0 (:read-errors result)) (:read-error result)))))

(defn- edge [i]
  {:kg-edge/id (str "e" i) :kg-edge/from "n"
   :kg-edge/schema-text (apply str (repeatedly 2000 #(char (+ 97 (rand-int 26)))))})

(defn- count-edges [s]
  (kg/query s '[:find (count ?e) . :where [?e :kg-edge/id _]]))

(defn- map-mib [s] (child/conn-map-mib (kg/ensure-conn! s)))

(defn- fill!
  "Transact batches of `n` edges until one throws. Returns [accepted throwable]."
  [s n]
  (loop [i 0]
    (if-let [t (try (kg/transact! s (mapv edge (range i (+ i n)))) nil
                    (catch Exception e e))]
      [i t]
      (if (< i 20000) (recur (+ i n)) [i nil]))))

(deftest reopening-a-full-store-makes-room
  (with-tmp [dir]
    (let [s (store/create-store {:db-path (str dir "/db") :base-schema child/schema
                                 :map-size-mib 8})]
      (try
        (let [[n t] (fill! s 50)]
          (is (= {:err :storage/map-full :map-size-mib 8 :retryable? false}
                 (dissoc (ex-data t) :db-path)))
          (is (= n (count-edges s)))
          (is (= 8 (map-mib s)))
          (kg/reset-conn! s)
          (is (< 8 (map-mib s)))
          (kg/transact! s (mapv edge (range n (+ n 50))))
          (is (= (+ n 50) (count-edges s))))
        (finally (kg/close! s))))))

(deftest a-full-wal-store-is-not-remapped-and-loses-nothing
  ;; A map that fills after the WAL record is durable makes datalevin report
  ;; :txlog/write-committed instead; the reopen then replays that batch.
  (doseq [n [1 50]]
    (testing (str "batches of " n)
      (with-tmp [dir]
        (let [s (store/create-store {:db-path (str dir "/db") :base-schema child/schema
                                     :map-size-mib 6
                                     :conn-opts {:kv-opts {:wal? true}}})]
          (try
            (let [[accepted t] (fill! s n)]
              (is (some? t) "the store filled up and said so")
              (is (= accepted (count-edges s)))
              (is (= 6 (map-mib s)))
              (kg/reset-conn! s)
              (is (< 6 (map-mib s)))
              (is (contains? #{accepted (+ accepted n)} (count-edges s)))
              (kg/transact! s [(edge "after")]))
            (finally (kg/close! s))))))))

(deftest the-size-applies-to-an-existing-file
  (with-tmp [dir]
    (let [path (str dir "/db")]
      (d/close (d/get-conn path {}))
      (let [s (store/create-store {:db-path path})]
        (try (is (= map-size/default-map-size-mib (map-mib s)))
             (finally (kg/close! s)))))))

(deftest a-writemap-store-keeps-its-size
  ;; LMDB extends the file to the whole map under :writemap.
  (with-tmp [dir]
    (let [path (str dir "/db")
          s    (store/create-store
                {:db-path path
                 :conn-opts {:kv-opts {:flags (conj c/default-env-flags :writemap)}}})]
      (try
        (binding [c/*init-db-size* 7] (kg/ensure-conn! s))
        (is (= 7 (map-mib s)))
        (is (= (* 7 1048576) (.length (io/file path "data.mdb"))))
        (finally (kg/close! s))))))

(deftest open-size-mib-test
  (with-tmp [dir]
    (let [size #(map-size/open-size-mib (merge {:db-path dir} %))]
      (testing "no file"
        (is (= map-size/default-map-size-mib (size {})))
        (is (= 30 (size {:map-size-mib 30}))))
      (with-open [f (RandomAccessFile. (io/file dir "data.mdb") "rw")]
        (.setLength f (* 20 1048576)))
      (testing "a file over half the wanted size gets twice its own"
        (is (= 40 (size {:map-size-mib 30})))
        (is (= 50 (size {:map-size-mib 50}))))
      (testing "writemap is only sized on request"
        (let [wm {:conn-opts {:kv-opts {:flags #{:writemap}}}}]
          (is (nil? (size wm)))
          (is (= 30 (size (assoc wm :map-size-mib 30))))))
      (testing "a bad size is refused"
        (is (thrown? clojure.lang.ExceptionInfo (size {:map-size-mib 0})))
        (is (thrown? clojure.lang.ExceptionInfo (size {:map-size-mib "big"})))))))
