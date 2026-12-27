(ns hive-datalevin.kg.recovery
  "Datalevin store-open self-heal. Classify an LMDB open failure and apply a
   recovery policy so the store returns to health without operator action.
   `heal-and-open!` composes classification + policy + the caller's `open-fn`;
   it never opens the db itself, keeping this ns driver-agnostic at compile time."
  (:require [clojure.java.io :as io]
            [clojure.string :as str]
            [hive-dsl.result :refer [rescue]]
            [taoensso.timbre :as log]
            [malli.core :as m]))
;; SPDX-License-Identifier: MIT

;; -----------------------------------------------------------------------------
;; Classification — pure
;; -----------------------------------------------------------------------------

(def ^:private corrupt-signatures
  "Substrings indicating on-disk corruption. Conservative — ambiguous cases stay
   :unknown. Covers LMDB page errors (MDB_*) and datalevin txn-log corruption
   (upstream wording varies: txn-log / txlog / WAL)."
  ["MDB_CORRUPTED"
   "MDB_PAGE_NOTFOUND"
   "MDB_INVALID"
   "MDB_CURSOR_FULL"
   "Page not found"
   "WAL corrupt"
   "txlog corrupt"
   "Invalid txlog"
   "Invalid txn-log"
   "Txn-log segment"
   "txn-log corrupt"
   "txn-log"
   "checksum mismatch"])

(def ^:private lock-signatures
  ["Resource temporarily unavailable"
   "MDB_BUSY"
   "EAGAIN"
   "lock"])

(def ^:private version-signatures
  ["MDB_VERSION_MISMATCH"
   "version mismatch"
   "schema version"])

(defn- match-any?
  [^String msg signatures]
  (when msg
    (boolean (some #(str/includes? msg %) signatures))))

(def ^:private not-corruption-signatures
  "Substrings of failures raised BEFORE the store file is read, so they say
   nothing about the store's content. `Shutdown in progress` is what
   `Runtime.addShutdownHook` throws once JVM shutdown has begun (datalevin's
   native open registers a hook). Such a failure is never healed: no retry,
   no recovery rung."
  ["Shutdown in progress"])

(defn- not-corruption-failure?
  "True when any Throwable in `ex`'s cause chain carries a
   `not-corruption-signatures` message."
  [^Throwable ex]
  (loop [t ex]
    (cond
      (nil? t) false
      (match-any? (some-> t .getMessage str) not-corruption-signatures) true
      :else (recur (.getCause t)))))

(defn- classify-store-failure
  "Cause-chain walk over the store-content signatures: corrupt, version, lock.
   Returns `:wal-corrupt`, `:version-mismatch`, `:lock-contention` or
   `:unknown`."
  [^Throwable ex]
  (loop [t ex]
    (let [msg (some-> t .getMessage str)]
      (cond
        (match-any? msg corrupt-signatures)    :wal-corrupt
        (match-any? msg version-signatures)    :version-mismatch
        (match-any? msg lock-signatures)       :lock-contention
        (and t (.getCause t))                  (recur (.getCause t))
        :else                                  :unknown))))

(defn- address-space-failure? [ex]
  (boolean
   (some #(match-any? (ex-message %) ["Cannot allocate memory" "ENOMEM"])
         (take-while some? (iterate ex-cause ex)))))

(m/=> address-space-failure? [:=> [:cat [:maybe [:fn #(instance? Throwable %)]]] :boolean])

(defn classify-open-failure
  "Classify an LMDB open failure across the cause chain. JVM shutdown and
   address-space failures are :not-corruption and take precedence over
   :wal-corrupt, :lock-contention, :version-mismatch and :unknown."
  [^Throwable ex]
  (if (or (not-corruption-failure? ex) (address-space-failure? ex))
    :not-corruption
    (classify-store-failure ex)))

(def ^:private dead-conn-signatures
  "Substrings indicating a CLOSED (not corrupt) conn/env: the store's cached
   conn died behind its back. Distinct from `corrupt-signatures` — a dead conn
   heals by reopening, never by truncate/quarantine."
  ["ClosedChannelException"
   "(conn? conn)"
   "Database is closed"
   "env is closed"
   "closed"])

(defn unsafe-to-replay?
  "Any WAL outcome that allows a commit rules out a retry, even on a dead conn."
  [ex]
  (boolean
   (some #(#{:committed :indeterminate} (:outcome (ex-data %)))
         (take-while some? (iterate ex-cause ex)))))

(m/=> unsafe-to-replay? [:=> [:cat [:fn #(instance? Throwable %)]] :boolean])

(defn dead-conn-throwable?
  "True when `ex` indicates the operation ran against a closed conn/env —
   ClosedChannelException anywhere in the cause chain, datalevin's `(conn?
   conn)` assertion, or a 'closed' storage message. Corruption and domain
   errors return false; they must surface, not heal."
  [^Throwable ex]
  (boolean
   (when ex
     (loop [t ex]
       (cond
         (nil? t) false
         (instance? java.nio.channels.ClosedChannelException t) true
         (match-any? (some-> t .getMessage str) dead-conn-signatures) true
         :else (recur (.getCause t)))))))

;; -----------------------------------------------------------------------------
;; Quarantine — IO
;; -----------------------------------------------------------------------------

(defn jvm-shutting-down?
  "True once JVM shutdown has begun. Probes by registering and removing a
   no-op shutdown hook: `Runtime.addShutdownHook` throws IllegalStateException
   after shutdown starts, which is the same refusal that makes a datalevin
   open fail with `Shutdown in progress`. Never throws."
  []
  (let [rt   (Runtime/getRuntime)
        hook (Thread. ^Runnable (fn []))]
    (try
      (.addShutdownHook rt hook)
      (.removeShutdownHook rt hook)
      false
      (catch IllegalStateException _ true))))

(defn quarantine-path
  "Derive the quarantine path for `db-path`. Deterministic given a timestamp;
   defaults to `System/currentTimeMillis` for live calls."
  ([db-path] (quarantine-path db-path (System/currentTimeMillis)))
  ([db-path ts]
   (str db-path ".corrupt." ts)))

(defn quarantine!
  "Move the db directory aside to `quarantine-path`. Returns the new path on
   success, nil if the source doesn't exist. Throws on IO failure."
  ([db-path] (quarantine! db-path (quarantine-path db-path)))
  ([db-path target-path]
   (let [src (io/file db-path)]
     (when (.exists src)
       (let [dst (io/file target-path)]
         (when-not (.renameTo src dst)
           (throw (ex-info "Failed to quarantine corrupt datalevin store"
                           {:src db-path :dst target-path
                            :err :storage/quarantine-failed})))
         (log/warn "[storage/recovery] Quarantined corrupt datalevin store"
                   {:src db-path :dst target-path})
         target-path)))))

;; -----------------------------------------------------------------------------
;; Truncate — IO (datalevin txn-log tail-zero recovery)
;; -----------------------------------------------------------------------------

(defn- txlog-segment-dir
  "Locate the txn-log segment directory: `<db-path>/txlog/`."
  [db-path]
  (io/file db-path "txlog"))

(defn- segment-needs-heal?
  "Return :tail-zeroed if the segment loads only with
   `:allow-preallocated-tail? true`; :ok if strict scan succeeds;
   :unhealable if even lenient scan refuses the file."
  [^java.io.File seg-file]
  (let [path        (.getAbsolutePath seg-file)
        scan        (requiring-resolve 'datalevin.txlog/scan-segment)
        strict      (try (scan path {:collect-records? false
                                     :allow-preallocated-tail? false})
                         :ok
                         (catch Throwable _ :strict-failed))]
    (if (= :ok strict)
      :ok
      (try
        (let [lenient (scan path {:collect-records? false
                                  :allow-preallocated-tail? true})]
          (if (:partial-tail? lenient)
            :tail-zeroed
            :unhealable))
        (catch Throwable _ :unhealable)))))

(defn- forensic-copy!
  "Copy a segment file to a heal-backup sibling directory before truncate.
   Returns the backup path string."
  [^java.io.File seg-file db-path ts]
  (let [backup-dir (io/file (str db-path ".txlog-heal." ts))
        backup-fn  (io/file backup-dir
                            (str (.getName seg-file) ".before-truncate"))]
    (.mkdirs backup-dir)
    (io/copy seg-file backup-fn)
    (.getAbsolutePath backup-fn)))

(defn truncate-tail!
  "Walk the txn-log segment directory under `db-path`. For each segment whose
   strict scan fails but lenient scan reports `:partial-tail? true`, copy it
   aside and invoke datalevin's `truncate-partial-tail!`. Returns a vec of
   per-segment heal records; empty means no segment needed truncation."
  ([db-path] (truncate-tail! db-path (System/currentTimeMillis)))
  ([db-path ts]
   (let [seg-dir   (txlog-segment-dir db-path)
         seg-files (requiring-resolve 'datalevin.txlog/segment-files)
         truncate  (requiring-resolve 'datalevin.txlog/truncate-partial-tail!)
         segs      (when (.isDirectory seg-dir)
                     (seg-files (.getAbsolutePath seg-dir)))]
     (reduce
      (fn [acc {:keys [^java.io.File file]}]
        (try
          (case (segment-needs-heal? file)
            :ok          acc
            :tail-zeroed (let [backup (forensic-copy! file db-path ts)
                               result (truncate
                                       (.getAbsolutePath file)
                                       {:allow-preallocated-tail? true
                                        :collect-records? false})]
                           (log/warn "[storage/recovery] Truncated txn-log segment"
                                     {:path (.getAbsolutePath file)
                                      :backup backup
                                      :old-size (:old-size result)
                                      :new-size (:new-size result)
                                      :dropped-bytes (:dropped-bytes result)})
                           (conj acc (-> result
                                         (assoc :path (.getAbsolutePath file)
                                                :backup backup
                                                :sub-classification :tail-zeroed))))
            :unhealable  (do (log/warn "[storage/recovery] Segment unhealable — mid-segment corruption"
                                       {:path (.getAbsolutePath file)})
                             (conj acc {:path (.getAbsolutePath file)
                                        :truncated? false
                                        :sub-classification :mid-segment})))
          (catch Throwable t
            (log/error t "[storage/recovery] Segment heal failed"
                       {:path (.getAbsolutePath file)})
            (conj acc {:path (.getAbsolutePath file)
                       :truncated? false
                       :error (.getMessage t)}))))
      []
      segs))))

;; -----------------------------------------------------------------------------
;; Telemetry
;; -----------------------------------------------------------------------------

(defn- emit!
  "Best-effort dispatch into the host event bus. Late-resolves + rescue-wrapped
   so a missing handler is non-fatal and there is no compile-time event dep.

   Dispatches only when the host has a handler registered for `event-type`:
   an unhandled event is dropped here rather than printing the bus's
   `no handler for event` warning on every open failure."
  [event-type payload]
  (rescue nil
    (let [dispatch    (requiring-resolve 'hive-mcp.events.core/dispatch)
          registered? (requiring-resolve 'hive-mcp.events.core/handler-registered?)]
      (when (and dispatch registered? (registered? event-type))
        (dispatch [event-type payload])))))

;; -----------------------------------------------------------------------------
;; Policy dispatch
;; -----------------------------------------------------------------------------

(def default-policy
  "Operator-tunable default. `:strategy` may be a single keyword or a vector of
   keywords; a vector is tried left-to-right per failure until one returns
   `:retry`. `:max-attempts` is a positive int."
  {:strategy :throw
   :max-attempts 2})

(defn- apply-single-strategy
  "Run one recovery strategy keyword for a classified failure. Returns `:retry`
   (caller should re-attempt `open-fn`) or `:abort`."
  [strategy classification db-path ex]
  (case strategy
    :throw
    (do (emit! :storage/open-failed
               {:db-path db-path
                :classification classification
                :strategy strategy
                :message (.getMessage ex)})
        :abort)

    :audit
    (do (log/warn "[storage/recovery] Audit mode — would have applied recovery"
                  {:db-path db-path :classification classification})
        (emit! :storage/open-failed
               {:db-path db-path
                :classification classification
                :strategy strategy
                :audit-only true
                :message (.getMessage ex)})
        :abort)

    :truncate
    (if (= :wal-corrupt classification)
      (let [report (truncate-tail! db-path)
            healed (filter :truncated? report)]
        (if (seq healed)
          (do (emit! :storage/wal-truncated
                     {:db-path db-path
                      :classification classification
                      :segments report})
              :retry)
          (do (emit! :storage/open-failed
                     {:db-path db-path
                      :classification classification
                      :strategy strategy
                      :note (if (seq report)
                              "policy=:truncate but no segment had a recoverable tail (mid-segment corruption)"
                              "policy=:truncate but no segments found under txlog/")
                      :segments report
                      :message (.getMessage ex)})
              :abort)))
      (do (emit! :storage/open-failed
                 {:db-path db-path
                  :classification classification
                  :strategy strategy
                  :note "policy=:truncate but classification not :wal-corrupt"
                  :message (.getMessage ex)})
          :abort))

    :quarantine
    (if (= :wal-corrupt classification)
      (let [target (quarantine! db-path)]
        (emit! :storage/wal-quarantined
               {:db-path db-path
                :quarantine-path target
                :classification classification})
        :retry)
      (do (emit! :storage/open-failed
                 {:db-path db-path
                  :classification classification
                  :strategy strategy
                  :note "policy=quarantine but classification not :wal-corrupt"
                  :message (.getMessage ex)})
          :abort))))

(defn- apply-strategy
  "Dispatch `strategy` to the per-failure handler and return `:retry` or
   `:abort`. `strategy` is a keyword, a vector of keywords walked
   left-to-right (first `:retry` wins, `:abort` if all abort), or a
   recovery-strategy FUNCTION `(f classification db-path ex)` for a host that
   supplies its own policy."
  [strategy classification db-path ex]
  (if (fn? strategy)
    (strategy classification db-path ex)
    (if (sequential? strategy)
      (reduce
       (fn [_ s]
         (let [outcome (apply-single-strategy s classification db-path ex)]
           (if (= :retry outcome)
             (reduced :retry)
             :abort)))
       :abort
       strategy)
      (apply-single-strategy strategy classification db-path ex))))

;; -----------------------------------------------------------------------------
;; Public composition
;; -----------------------------------------------------------------------------

(def healable-classifications
  "Classifications positively identified from the failure itself. Only these
   may reach a recovery rung (`:truncate`, `:quarantine`, a strategy fn) or a
   retry. `:unknown` and `:not-corruption` are absent on purpose: a failure we
   cannot name, or one raised before the store was read, must never mutate a
   store that may be healthy (Never-NUKE-Data, axiom 20260428102603-3c7a5aff)."
  #{:wal-corrupt :lock-contention :version-mismatch})

(defn retryable-classification?
  "True when an open failure of `classification` may be re-attempted. An
   `:unknown` failure never is, whatever the policy answers; neither is a
   `:not-corruption` failure (JVM shutdown), which no rung can fix."
  [classification]
  (contains? healable-classifications classification))

(defn- retry-outcome
  "Final retry decision: the strategy's `outcome`, forced to `:abort` when
   `classification` is not retryable."
  [outcome classification]
  (if (and (= :retry outcome) (retryable-classification? classification))
    :retry
    :abort))

(defn- refuse-recovery
  "Outcome for a classification no rung may touch: emit one
   `:storage/open-failed` and abort without running the strategy."
  [strategy classification db-path ^Throwable ex]
  (emit! :storage/open-failed
         {:db-path db-path
          :classification classification
          :strategy strategy
          :note "classification not healable; no recovery rung ran"
          :message (.getMessage ex)})
  :abort)

(defn heal-and-open!
  "Attempt `(open-fn)`. On failure, classify, apply policy, retry up to
   `:max-attempts` total attempts. A failure classified `:unknown` is never
   retried: the thrown ex-data carries `:retryable? false`. Returns the conn value or rethrows the last
   exception with `:classification` in its `ex-data`.

   Only a classification in `healable-classifications` reaches the policy at
   all. `:unknown` and `:not-corruption` (e.g. `Shutdown in progress`) abort
   on the first failure with zero recovery rungs run, so neither can ever walk
   a ladder into `:truncate` or `:quarantine`.

   `policy` — see `default-policy`:
     :strategy     keyword | [keyword ...] from #{:throw :audit :truncate :quarantine}
     :max-attempts positive int (default 2)

   `db-path` is the directory `open-fn` opens; a policy may mutate that on-disk
   state before re-invoking `open-fn`. `open-fn` is a 0-arg thunk producing the
   conn — a thunk (not a fixed datalevin call) keeps this ns storage-agnostic."
  [{:keys [policy db-path]} open-fn]
  (let [{:keys [strategy max-attempts]} (merge default-policy policy)]
    (loop [attempt 1
           last-ex nil]
      (if (> attempt max-attempts)
        (throw (ex-info "heal-and-open! exhausted attempts"
                        {:db-path db-path
                         :attempts (dec attempt)
                         :classification (some-> last-ex classify-open-failure)
                         :err :storage/heal-exhausted}
                        last-ex))
        (let [result (try {:ok (open-fn)}
                          (catch Throwable t {:ex t}))]
          (if-let [conn (:ok result)]
            conn
            (let [ex (:ex result)
                  classification (classify-open-failure ex)
                  healable? (retryable-classification? classification)]
              (log/warn ex "[storage/recovery] Open attempt"
                        attempt "of" max-attempts "failed"
                        {:db-path db-path :classification classification})
              (case (if healable?
                      (retry-outcome (apply-strategy strategy classification db-path ex)
                                     classification)
                      (refuse-recovery strategy classification db-path ex))
                :retry  (recur (inc attempt) ex)
                :abort  (throw (ex-info (if (address-space-failure? ex)
                                          (str "Datalevin open failed: cannot allocate memory. "
                                               "Check address space or lower :map-size-mib.")
                                          "Datalevin open failed and policy aborted retry")
                                        {:db-path db-path
                                         :classification classification
                                         :strategy strategy
                                         :retryable? healable?
                                         :err :storage/open-aborted}
                                        ex))))))))))