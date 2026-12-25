(ns hive-datalevin.kg.platform-thread
  "Keeps LMDB write transactions off virtual threads.

   LMDB binds a write transaction to the OS thread that began it, and only that
   thread can release the write mutex. A virtual thread may change its OS thread
   whenever it blocks, since JDK 24 also inside a monitor. A write begun on one
   carrier and committed on another leaves the mutex locked: every later writer
   of the store, in any process, waits for ever.")
;; SPDX-License-Identifier: MIT

(defn- join!
  "Wait for `thread` to end, however often the caller is interrupted; the
   interrupt is restored afterwards."
  [^Thread thread]
  (loop [interrupted? false]
    (if (try (.join thread) true (catch InterruptedException _ false))
      (when interrupted? (.interrupt (Thread/currentThread)))
      (recur true))))

(defn call
  "Call `f` (0-arg) on a platform thread and return its value or throw what it
   threw, the same object. A platform caller runs `f` itself. For a virtual
   caller a new thread runs it with the caller's dynamic bindings; an interrupt
   of the caller does not reach `f`, and `call` still returns only when `f` is
   done.

   The caller's monitors are not held by that thread: never call this inside a
   `locking` that `f` needs too."
  [f]
  (if-not (.isVirtual (Thread/currentThread))
    (f)
    (let [outcome (volatile! nil)
          run     (bound-fn* #(vreset! outcome (try {:value (f)}
                                                    (catch Throwable t {:thrown t}))))
          thread  (doto (Thread. ^Runnable run "hive-datalevin-write")
                    (.setDaemon true)
                    (.start))]
      (join! thread)
      (if-let [t (:thrown @outcome)]
        (throw t)
        (:value @outcome)))))
