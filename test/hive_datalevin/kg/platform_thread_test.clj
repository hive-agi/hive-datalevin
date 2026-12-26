(ns hive-datalevin.kg.platform-thread-test
  "LMDB binds a write transaction to the OS thread that began it. A virtual
   thread can change its OS thread in between, so every store call that can
   begin a write transaction runs on a platform thread."
  (:require [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [datalevin.core :as d]
            [hive-datalevin.kg.store :as store]
            [hive-spi.kg.conn-init :as ci]
            [hive-spi.kg.protocol :as kg]
            [datalevin.storage :as storage]
            [datalevin.constants :as c])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]
           [java.util.concurrent CountDownLatch TimeUnit]))
;; SPDX-License-Identifier: MIT

(def ^:dynamic *caller* nil)

(defn- tmp-dir []
  (str (Files/createTempDirectory "dtlv-vthread" (make-array FileAttribute 0))))

(defn- delete-tree! [dir]
  (run! #(.delete ^java.io.File %) (reverse (file-seq (io/file dir)))))

(defn- start-virtual ^Thread [f]
  (.start (Thread/ofVirtual) ^Runnable f))

(defn- on-virtual
  "Run `f` on a virtual thread, bindings conveyed. Returns {:ok v} or {:ex t};
   {:ex :timeout} after 60 s, so a deadlock fails the test."
  [f]
  (let [out (promise)]
    (start-virtual (bound-fn []
                     (deliver out (try {:ok (f)} (catch Throwable t {:ex t})))))
    (deref out 60000 {:ex :timeout})))

(defn- with-stubs
  "Call `(f store calls)` with datalevin's open, transact! and close stubbed.
   Each stub conjs [op thread *caller*] to `calls`. `transact` replaces the body
   of the transact! stub."
  ([f] (with-stubs (constantly :report) f))
  ([transact f]
   (let [dir   (tmp-dir)
         calls (atom [])
         note! #(swap! calls conj [% (Thread/currentThread) *caller*])]
     (try
       (with-redefs [d/get-conn  (fn [& _] (note! :open) (atom ::db))
                     d/closed?   (constantly false)
                     d/transact! (fn [& args] (note! :transact) (apply transact args))
                     d/close     (fn [_] (note! :close) nil)]
         (f (store/create-store {:db-path (str dir "/db")}) calls))
       (finally (delete-tree! dir))))))

(defn- ops [calls] (mapv first calls))

(defn- virtual-ops [calls]
  (vec (keep (fn [[op ^Thread t]] (when (.isVirtual t) op)) calls)))

(deftest no-write-runs-on-a-virtual-thread
  (doseq [[label call expected]
          [["opening"             kg/ensure-conn!                   [:open]]
           ["a read that opens"   kg/db-snapshot                    [:open]]
           ["transact!"           #(kg/transact! % [])              [:open :transact]]
           ["reset-conn!"         #(do (kg/ensure-conn! %) (kg/reset-conn! %))
            [:open :close :open]]
           ["close!"              #(do (kg/ensure-conn! %) (kg/close! %))
            [:open :close]]
           ["delete-database!"    #(do (kg/ensure-conn! %)
                                       (kg/delete-database! % :i-mean-it))
            [:open :close]]]]
    (testing label
      (with-stubs
        (fn [s calls]
          (with-redefs [d/db (fn [_] ::db)]
            (is (nil? (:ex (on-virtual #(call s))))))
          (is (= expected (ops @calls)))
          (is (= [] (virtual-ops @calls))))))))

(deftest a-stale-conn-is-replaced-on-a-platform-thread
  (with-stubs
    (fn [s calls]
      (let [stale (kg/ensure-conn! s)]
        (reset! calls [])
        (with-redefs [d/closed? #(identical? stale %)]
          (let [fresh (:ok (on-virtual #(kg/ensure-conn! s)))]
            (is (some? fresh))
            (is (not (identical? stale fresh)))
            (is (identical? fresh (ci/snapshot (:conn-init s))))))
        (is (= [:close :open] (ops @calls)))
        (is (= [] (virtual-ops @calls)))))))

(deftest a-heal-inside-transact!-stays-on-one-platform-thread
  (let [failed? (atom false)]
    (with-stubs
      (fn [& _]
        (when (compare-and-set! failed? false true)
          (throw (java.nio.channels.ClosedChannelException.)))
        :report)
      (fn [s calls]
        (is (= {:ok :report} (on-virtual #(kg/transact! s []))))
        (is (= [:open :transact :close :open :transact] (ops @calls)))
        (is (= [] (virtual-ops @calls)))
        (is (= 1 (count (distinct (map second @calls)))))))))

(deftest the-callers-bindings-are-seen-inside
  (with-stubs
    (fn [s calls]
      (binding [*caller* ::me]
        (on-virtual #(do (kg/transact! s []) (kg/reset-conn! s) (kg/close! s))))
      (is (= [:open :transact :close :open :close] (ops @calls)))
      (is (= #{::me} (set (map peek @calls)))))))

(deftest the-original-exception-comes-back
  (doseq [^Throwable ex [(ex-info "refused" {:err :test/refused})
                         (AssertionError. "an Error, not an Exception")]]
    (with-stubs
      (fn [& _] (throw ex))
      (fn [s _]
        (is (identical? ex (:ex (on-virtual #(kg/transact! s [])))))))))

(deftest an-interrupt-of-the-caller-does-not-reach-the-write
  (let [entered (CountDownLatch. 1)
        release (CountDownLatch. 1)
        out     (promise)]
    (with-stubs
      (fn [& _]
        (.countDown entered)
        (.await release 30 TimeUnit/SECONDS)
        (when (Thread/interrupted) (throw (InterruptedException.)))
        :committed)
      (fn [s _]
        (let [caller (start-virtual
                      #(deliver out (try [(kg/transact! s [])
                                          (.isInterrupted (Thread/currentThread))]
                                         (catch Throwable t t))))]
          (is (.await entered 30 TimeUnit/SECONDS))
          (.interrupt caller)
          (is (= ::waiting (deref out 200 ::waiting))
              "the caller does not leave a write behind")
          (.countDown release)
          (is (= [:committed true] (deref out 30000 ::timeout))
              "the write went through and the caller is still interrupted"))))))

(deftest a-platform-caller-keeps-its-own-thread
  (with-stubs
    (fn [s calls]
      (kg/transact! s [])
      (kg/reset-conn! s)
      (kg/close! s)
      (is (= [:open :transact :close :open :close] (ops @calls)))
      (is (= #{(Thread/currentThread)} (set (map second @calls)))))))

(deftest a-query-stores-its-samples-on-a-platform-thread
  ;; The query planner writes: the first plan over a large attribute samples it
  ;; and transacts the sample, on the thread that called q.
  (let [dir     (tmp-dir)
        s       (store/create-store {:db-path     (str dir "/db")
                                     :base-schema {:kg-edge/from {} :kg-edge/to {}}
                                     :conn-opts   {:background-sampling? false}})
        n       (* 3 (long c/init-exec-size-threshold))
        threads (atom [])
        spy     (fn [f] (fn [& args]
                          (swap! threads conj (Thread/currentThread))
                          (apply f args)))
        q       '[:find (count ?a) . :where
                  [?a :kg-edge/to ?x] [?b :kg-edge/from ?x]]]
    (try
      (kg/transact! s (for [i (range n)]
                        {:kg-edge/from (str "n" i) :kg-edge/to (str "n" (inc i))}))
      (with-redefs [storage/e-sample*      (spy storage/e-sample*)
                    storage/default-ratio* (spy storage/default-ratio*)]
        (is (= {:ok (dec n)} (on-virtual #(kg/query s q)))))
      (is (seq @threads) "precondition: the planner sampled")
      (is (not-any? #(.isVirtual ^Thread %) @threads))
      (finally (kg/close! s) (delete-tree! dir)))))

(defn- run-child
  "Run the virtual-writer workload in its own JVM. Returns {:exit :result :out}."
  [dir opts]
  (let [out  (io/file dir "child.out")
        proc (-> (ProcessBuilder.
                  ^java.util.List
                  [(str (System/getProperty "java.home") "/bin/java")
                   "-Xmx512m" "-Djdk.virtualThreadScheduler.parallelism=8"
                   "-cp" (System/getProperty "java.class.path")
                   "clojure.main" "-m" "hive-datalevin.kg.virtual-writers-child"
                   (pr-str (assoc opts :dir dir))])
                 (.redirectErrorStream true)
                 (.redirectOutput out)
                 (.start))
        done (.waitFor proc 300 TimeUnit/SECONDS)]
    (when-not done (.waitFor (.destroyForcibly proc)))
    (let [text (slurp out)]
      {:exit   (if done (.exitValue proc) :timeout)
       :result (some #(when (str/starts-with? % "RESULT ") (edn/read-string (subs % 7)))
                     (str/split-lines text))
       :out    text})))

(deftest many-virtual-writers-do-not-freeze-the-store
  (let [dir (tmp-dir)]
    (try
      (let [{:keys [exit result out]}
            (run-child dir {:writers 64 :per-writer 50 :readers 16 :stall-ms 20000})]
        (is (= 0 exit) out)
        (is (false? (:frozen? result)) (pr-str result))
        (is (= 0 (:errors result)) (:error result))
        (is (= (:wanted result) (:writes result)))
        (is (= (* 5 (:wanted result)) (:visible result))))
      (finally (delete-tree! dir)))))
